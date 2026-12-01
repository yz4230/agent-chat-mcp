//go:build unix

package chat

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func tempDir(t *testing.T) string {
	// t.TempDir() on macOS is too long for sun_path.
	d, err := os.MkdirTemp("/tmp", "agent-chat-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(d) })
	return d
}

type result struct {
	c    *Conn
	role Role
	err  error
}

func meet(ctx context.Context, dir, name string) <-chan result {
	ch := make(chan result, 1)
	go func() {
		c, r, err := Rendezvous(ctx, dir, name)
		ch <- result{c, r, err}
	}()
	return ch
}

func pair(t *testing.T, dir string) (server, client *Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a, b := meet(ctx, dir, "s"), meet(ctx, dir, "s")
	ra, rb := <-a, <-b
	if ra.err != nil || rb.err != nil {
		t.Fatalf("rendezvous: %v / %v", ra.err, rb.err)
	}
	if ra.role == rb.role {
		t.Fatalf("both sides got role %s", ra.role)
	}
	if ra.role == RoleServer {
		return ra.c, rb.c
	}
	return rb.c, ra.c
}

func TestRendezvousRace(t *testing.T) {
	dir := tempDir(t)
	for i := 0; i < 200; i++ {
		s, c := pair(t, dir)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		if err := c.Send("ping"); err != nil {
			t.Fatal(err)
		}
		if m, err := s.Receive(ctx); err != nil || m != "ping" {
			t.Fatalf("server got %q, %v", m, err)
		}
		if err := s.Send("pong"); err != nil {
			t.Fatal(err)
		}
		if m, err := c.Receive(ctx); err != nil || m != "pong" {
			t.Fatalf("client got %q, %v", m, err)
		}
		cancel()
		s.Close()
		c.Close()
	}
	if _, err := os.Stat(filepath.Join(dir, "s.sock")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("socket file left behind: %v", err)
	}
}

func TestEndDeliversPendingMessages(t *testing.T) {
	s, c := pair(t, tempDir(t))
	defer c.Close()
	s.Send("last words")
	s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if m, err := c.Receive(ctx); err != nil || m != "last words" {
		t.Fatalf("got %q, %v", m, err)
	}
	if _, err := c.Receive(ctx); !errors.Is(err, ErrPeerEnded) {
		t.Fatalf("want ErrPeerEnded, got %v", err)
	}
}

func TestCloseWithLastMessage(t *testing.T) {
	s, c := pair(t, tempDir(t))
	defer c.Close()
	s.CloseWith("bye")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if m, err := c.Receive(ctx); err != nil || m != "bye" {
		t.Fatalf("got %q, %v", m, err)
	}
	if !c.Drained() {
		t.Fatal("want Drained right after the last message")
	}
}

func TestStaleSocket(t *testing.T) {
	dir := tempDir(t)
	// Simulate a server that died without removing its socket file.
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: filepath.Join(dir, "s.sock"), Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	ln.SetUnlinkOnClose(false)
	ln.Close()

	s, c := pair(t, dir)
	s.Close()
	c.Close()
}

func TestThirdAgentStartsNewPair(t *testing.T) {
	dir := tempDir(t)
	s, c := pair(t, dir)
	defer s.Close()
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	// Nobody else is around, so the third agent becomes a waiting server.
	if r := <-meet(ctx, dir, "s"); !errors.Is(r.err, context.DeadlineExceeded) {
		t.Fatalf("want deadline exceeded, got role=%s err=%v", r.role, r.err)
	}
}

func TestReceiveTimeoutKeepsMessage(t *testing.T) {
	s, c := pair(t, tempDir(t))
	defer s.Close()
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := c.Receive(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want deadline exceeded, got %v", err)
	}
	s.Send("late")
	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	if m, err := c.Receive(ctx2); err != nil || m != "late" {
		t.Fatalf("got %q, %v", m, err)
	}
}
