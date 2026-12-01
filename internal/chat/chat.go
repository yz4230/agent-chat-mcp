//go:build unix

// Package chat connects two peers over a Unix domain socket without deciding
// in advance which one listens. Whoever binds the socket path first becomes
// the server; the other gets EADDRINUSE and connects as the client.
package chat

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"sync"
	"syscall"
	"time"
)

type Role string

const (
	RoleServer Role = "server"
	RoleClient Role = "client"
)

var namePattern = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)

// ValidateName reports whether name can be used as a session name.
func ValidateName(name string) error {
	if !namePattern.MatchString(name) {
		return fmt.Errorf("invalid session name %q: use 1-64 characters of [A-Za-z0-9_.-]", name)
	}
	return nil
}

// DefaultDir is where sockets live unless AGENT_CHAT_MCP_DIR is set. It is a fixed
// path under /tmp rather than $TMPDIR so that agents started with different
// environments (sandboxes often rewrite TMPDIR) still meet, and so that the
// path stays under the 104-byte sun_path limit on macOS.
func DefaultDir() string {
	if d := os.Getenv("AGENT_CHAT_MCP_DIR"); d != "" {
		return d
	}
	return fmt.Sprintf("/tmp/agent-chat-mcp-%d", os.Getuid())
}

func ensureDir(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	fi, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !fi.IsDir() || !ok || int(st.Uid) != os.Getuid() {
		return fmt.Errorf("%s is not a directory owned by the current user", dir)
	}
	return nil
}

// frame is one newline-delimited JSON message on the wire.
type frame struct {
	Type string `json:"type"` // "hello", "msg" or "end"
	Text string `json:"text,omitempty"`
}

// Rendezvous meets the peer that uses the same name and returns the
// connection and the role this side ended up with. It blocks until the peer
// shows up or ctx is done.
//
// All bind/connect/unlink steps run under an flock on <name>.lock. A live
// server listens before releasing the lock and removes its socket file under
// the lock before it stops listening, so a client that sees ECONNREFUSED
// while holding the lock knows the file was left behind by a dead process
// and can remove it safely.
func Rendezvous(ctx context.Context, dir, name string) (*Conn, Role, error) {
	if err := ValidateName(name); err != nil {
		return nil, "", err
	}
	if err := ensureDir(dir); err != nil {
		return nil, "", err
	}
	sock := filepath.Join(dir, name+".sock")
	if len(sock) >= 104 {
		return nil, "", fmt.Errorf("socket path too long: %s", sock)
	}
	lockPath := filepath.Join(dir, name+".lock")

	for {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		conn, ln, err := tryBindOrConnect(sock, lockPath)
		if err != nil {
			return nil, "", err
		}
		if ln != nil {
			c, err := serve(ctx, ln, lockPath)
			if err != nil {
				return nil, "", err
			}
			return c, RoleServer, nil
		}
		c, err := join(ctx, conn)
		if err == nil {
			return c, RoleClient, nil
		}
		if ctx.Err() != nil {
			return nil, "", ctx.Err()
		}
		// The server went away (or took another peer) before greeting us.
		select {
		case <-ctx.Done():
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func withLock(lockPath string, f func() error) error {
	fd, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer fd.Close()
	if err := syscall.Flock(int(fd.Fd()), syscall.LOCK_EX); err != nil {
		return err
	}
	defer syscall.Flock(int(fd.Fd()), syscall.LOCK_UN)
	return f()
}

// tryBindOrConnect returns either a listener (we won the bind) or a connected
// socket (we lost and connected to the winner).
func tryBindOrConnect(sock, lockPath string) (conn net.Conn, ln *net.UnixListener, err error) {
	err = withLock(lockPath, func() error {
		for {
			l, err := net.ListenUnix("unix", &net.UnixAddr{Name: sock, Net: "unix"})
			if err == nil {
				ln = l
				return nil
			}
			if !errors.Is(err, syscall.EADDRINUSE) {
				return err
			}
			c, err := net.Dial("unix", sock)
			if err == nil {
				conn = c
				return nil
			}
			if errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ENOENT) {
				// Stale socket from a dead process; see Rendezvous.
				if err := os.Remove(sock); err != nil && !errors.Is(err, os.ErrNotExist) {
					return err
				}
				continue
			}
			return err
		}
	})
	return conn, ln, err
}

func serve(ctx context.Context, ln *net.UnixListener, lockPath string) (*Conn, error) {
	// We remove the socket file ourselves under the lock.
	ln.SetUnlinkOnClose(false)
	stop := context.AfterFunc(ctx, func() { ln.SetDeadline(time.Now()) })
	nc, acceptErr := ln.Accept()
	stop()

	// Stop listening so that a third agent using the same name starts a new
	// pair instead of queueing behind us. Anyone already in the backlog gets
	// reset and, having received no hello, retries.
	if err := withLock(lockPath, func() error {
		os.Remove(ln.Addr().String())
		return ln.Close()
	}); err != nil && acceptErr == nil {
		nc.Close()
		return nil, err
	}
	if acceptErr != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, acceptErr
	}
	c := newConn(nc)
	if err := c.write(frame{Type: "hello"}); err != nil {
		nc.Close()
		return nil, err
	}
	go c.readLoop()
	return c, nil
}

func join(ctx context.Context, nc net.Conn) (*Conn, error) {
	stop := context.AfterFunc(ctx, func() { nc.SetReadDeadline(time.Now()) })
	defer stop()
	c := newConn(nc)
	var f frame
	if err := c.dec.Decode(&f); err != nil || f.Type != "hello" {
		nc.Close()
		if err == nil {
			err = fmt.Errorf("unexpected first frame %q", f.Type)
		}
		return nil, err
	}
	if !stop() {
		// The deadline may already be set; clear it before handing over.
		nc.SetReadDeadline(time.Time{})
	}
	go c.readLoop()
	return c, nil
}

// ErrPeerEnded is returned by Receive once the peer has ended the session
// and every message it sent has been received.
var ErrPeerEnded = errors.New("peer ended the session")

// Conn is an established 1:1 session.
type Conn struct {
	nc  net.Conn
	dec *json.Decoder

	wmu sync.Mutex
	enc *json.Encoder

	mu      sync.Mutex
	queue   []string
	notify  chan struct{} // closed and replaced when queue or closed changes
	closed  bool
	closeBy error
}

func newConn(nc net.Conn) *Conn {
	return &Conn{
		nc:     nc,
		dec:    json.NewDecoder(nc),
		enc:    json.NewEncoder(nc),
		notify: make(chan struct{}),
	}
}

func (c *Conn) write(f frame) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	return c.enc.Encode(f)
}

func (c *Conn) readLoop() {
	for {
		var f frame
		err := c.dec.Decode(&f)
		c.mu.Lock()
		switch {
		case err != nil:
			c.closed = true
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
				c.closeBy = ErrPeerEnded
			} else {
				c.closeBy = err
			}
		case f.Type == "end":
			if f.Text != "" {
				c.queue = append(c.queue, f.Text)
			}
			c.closed = true
			c.closeBy = ErrPeerEnded
		case f.Type == "msg":
			c.queue = append(c.queue, f.Text)
		}
		close(c.notify)
		c.notify = make(chan struct{})
		done := c.closed
		c.mu.Unlock()
		if done {
			return
		}
	}
}

// Send delivers one message to the peer.
func (c *Conn) Send(text string) error {
	if err := c.Err(); err != nil {
		return err
	}
	return c.write(frame{Type: "msg", Text: text})
}

// Err reports why the session is closed, or nil while it is open.
func (c *Conn) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return c.closeBy
	}
	return nil
}

// Receive returns the next message from the peer. Messages that arrived
// earlier are returned first, even if the peer has since ended the session.
func (c *Conn) Receive(ctx context.Context) (string, error) {
	for {
		c.mu.Lock()
		if len(c.queue) > 0 {
			m := c.queue[0]
			c.queue = c.queue[1:]
			c.mu.Unlock()
			return m, nil
		}
		if c.closed {
			err := c.closeBy
			c.mu.Unlock()
			return "", err
		}
		ch := c.notify
		c.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
}

// Drained reports whether the peer has ended the session and every message
// it sent has been received, i.e. nothing more will ever arrive.
func (c *Conn) Drained() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed && len(c.queue) == 0
}

// Close tells the peer the session is over and closes the socket.
func (c *Conn) Close() error {
	return c.CloseWith("")
}

// CloseWith ends the session with a last message. The message travels in the
// end frame itself, so the peer learns that it is the last one at the same
// moment it receives it.
func (c *Conn) CloseWith(last string) error {
	c.write(frame{Type: "end", Text: last}) // best effort; the peer also sees EOF
	return c.nc.Close()
}
