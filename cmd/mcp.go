package cmd

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/spf13/cobra"
	"github.com/yz4230/agent-chat-mcp/internal/chat"
)

const (
	defaultStartTimeout = 10 * time.Minute
	// Replies come from another LLM that may run tools before answering.
	defaultSendTimeout = 30 * time.Minute
)

// How long `start` itself blocks before returning while the rendezvous
// continues in the background. Kept short so that a client giving up on the
// call never leaves a hidden rendezvous behind. A variable for tests.
var startGrace = 2 * time.Second

var mcpCmd = &cobra.Command{
	Use:   "mcp",
	Short: "Run the MCP server over stdio",
	Args:  cobra.NoArgs,
	// Errors here are runtime failures, not usage mistakes.
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		// stdout carries JSON-RPC frames, so anything else must go to stderr
		// (the default logger set up in rootCmd already writes there).
		ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
		defer stop()

		t := newChatter(chat.DefaultDir())
		defer t.closeAll()
		slog.Info("starting MCP server on stdio", "dir", t.dir)
		err := newMCPServer(t).Run(ctx, &mcp.StdioTransport{})
		if ctx.Err() != nil {
			return nil // stopped by a signal
		}
		return err
	},
}

func init() {
	rootCmd.AddCommand(mcpCmd)
}

func newMCPServer(t *chatter) *mcp.Server {
	server := mcp.NewServer(&mcp.Implementation{
		Name:    "agent-chat-mcp",
		Version: version(),
	}, &mcp.ServerOptions{
		Logger: slog.Default(),
		Instructions: "Talk 1:1 with another agent. Both agents call `start` with the same session name and get a " +
			"`session_id`; then they take turns with `send`, which delivers a message and waits for the reply. " +
			"Call `end` when the conversation is over. Always pass the `session_id` you got from `start`.",
	})

	mcp.AddTool(server, &mcp.Tool{
		Name: "start",
		Description: "Start a 1:1 session with another agent that calls `start` with the same session name. " +
			"Returns a `session_id` right away, even if the other agent has not joined yet; pass it to `send` and " +
			"`end`. Call `start` once per conversation. Agree on who speaks first beforehand: the first speaker " +
			"calls `send` with a message; the other calls `send` without a message to wait for it.",
	}, t.start)

	mcp.AddTool(server, &mcp.Tool{
		Name: "send",
		Description: "Send a message to the other agent and wait for its reply. If the other agent has not joined " +
			"yet, this first waits for it to join. Omit `message` to only wait (e.g. to receive the first message, " +
			"or a reply that timed out earlier). On timeout the reply is not lost: call `send` again without a " +
			"message to keep waiting.",
	}, t.send)

	mcp.AddTool(server, &mcp.Tool{
		Name: "end",
		Description: "End a session, optionally with a last message (e.g. a closing remark) that needs no reply. " +
			"Use this instead of `send` for your final words. The other agent receives the message together with " +
			"a notice that the session ended. Also cancels waiting for an agent that has not joined yet.",
	}, t.end)

	return server
}

// session is one conversation. A single MCP server process may hold many:
// clients such as Claude Desktop share one process across all their
// conversations, so sessions are addressed by ID rather than kept per process.
type session struct {
	id, name string
	cancel   context.CancelFunc // stops a rendezvous still in progress

	ready chan struct{} // closed once the rendezvous has finished
	conn  *chat.Conn    // set before ready is closed, nil on failure
	role  chat.Role
	err   error
}

type chatter struct {
	dir string

	mu       sync.Mutex
	sessions map[string]*session
}

func newChatter(dir string) *chatter {
	return &chatter{dir: dir, sessions: map[string]*session{}}
}

type startInput struct {
	Session    string `json:"session" jsonschema:"session name shared with the other agent: 1-64 characters of [A-Za-z0-9_.-]"`
	TimeoutSec int    `json:"timeout_sec,omitempty" jsonschema:"seconds to wait for the other agent to join (default 600)"`
}

type sendInput struct {
	SessionID  string `json:"session_id" jsonschema:"the session_id returned by start"`
	Message    string `json:"message,omitempty" jsonschema:"message to send; omit to only wait for the next message"`
	TimeoutSec int    `json:"timeout_sec,omitempty" jsonschema:"seconds to wait for the reply, including waiting for the other agent to join (default 1800)"`
}

type endInput struct {
	SessionID string `json:"session_id" jsonschema:"the session_id returned by start"`
	Message   string `json:"message,omitempty" jsonschema:"optional last message (e.g. a closing remark) delivered before the session ends; no reply is awaited"`
}

func text(s string) *mcp.CallToolResult {
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: s}}}
}

func toolError(s string) *mcp.CallToolResult {
	r := text(s)
	r.IsError = true
	return r
}

func timeoutOr(sec int, def time.Duration) time.Duration {
	if sec > 0 {
		return time.Duration(sec) * time.Second
	}
	return def
}

func newID(name string) string {
	b := make([]byte, 3)
	rand.Read(b)
	return name + "-" + hex.EncodeToString(b)
}

func (t *chatter) start(ctx context.Context, _ *mcp.CallToolRequest, in startInput) (*mcp.CallToolResult, any, error) {
	if err := chat.ValidateName(in.Session); err != nil {
		return toolError(err.Error()), nil, nil
	}
	joinTimeout := timeoutOr(in.TimeoutSec, defaultStartTimeout)
	// The rendezvous outlives this call, so it must not use the request ctx.
	rctx, cancel := context.WithTimeout(context.Background(), joinTimeout)
	s := &session{id: newID(in.Session), name: in.Session, cancel: cancel, ready: make(chan struct{})}

	t.mu.Lock()
	t.sessions[s.id] = s
	t.mu.Unlock()
	slog.Info("start", "session_id", s.id)

	go func() {
		defer cancel()
		conn, role, err := chat.Rendezvous(rctx, t.dir, s.name)
		t.mu.Lock()
		_, alive := t.sessions[s.id]
		t.mu.Unlock()
		if err == nil && !alive {
			// Ended while we were connecting.
			conn.Close()
			conn, err = nil, context.Canceled
		}
		s.conn, s.role, s.err = conn, role, err
		close(s.ready)
		slog.Info("rendezvous finished", "session_id", s.id, "role", role, "err", err)
	}()

	select {
	case <-s.ready:
		if s.err != nil {
			t.remove(s)
			return toolError(fmt.Sprintf("start failed: %v", s.err)), nil, nil
		}
		return text(fmt.Sprintf("Connected to the other agent in session %q (role: %s).\nsession_id: %s",
			s.name, s.role, s.id)), nil, nil
	case <-time.After(startGrace):
	case <-ctx.Done():
	}
	return text(fmt.Sprintf("Waiting for the other agent to join session %q (up to %s). "+
		"`send` waits for it to join before sending.\nsession_id: %s", s.name, joinTimeout, s.id)), nil, nil
}

func (t *chatter) lookup(id string) *session {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.sessions[id]
}

// remove forgets the session and returns whether this call removed it.
func (t *chatter) remove(s *session) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.sessions[s.id] != s {
		return false
	}
	delete(t.sessions, s.id)
	return true
}

func unknown(id string) *mcp.CallToolResult {
	return toolError(fmt.Sprintf("unknown session_id %q: it has ended or never existed; call `start` to begin a new session", id))
}

func (t *chatter) send(ctx context.Context, _ *mcp.CallToolRequest, in sendInput) (*mcp.CallToolResult, any, error) {
	s := t.lookup(in.SessionID)
	if s == nil {
		return unknown(in.SessionID), nil, nil
	}
	slog.Info("send", "session_id", s.id, "bytes", len(in.Message))

	timeout := timeoutOr(in.TimeoutSec, defaultSendTimeout)
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	select {
	case <-s.ready:
	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			note := ""
			if in.Message != "" {
				note = " Your message was NOT sent; send it again."
			}
			return text(fmt.Sprintf("[the other agent has not joined within %s.%s Call `send` again to keep waiting]", timeout, note)), nil, nil
		}
		return nil, nil, ctx.Err()
	}
	if s.err != nil {
		t.remove(s)
		if errors.Is(s.err, context.DeadlineExceeded) {
			return toolError(fmt.Sprintf("no agent joined session %q before the timeout; the session is gone", s.name)), nil, nil
		}
		return toolError(fmt.Sprintf("session %q could not be established: %v", s.name, s.err)), nil, nil
	}
	c := s.conn

	if in.Message != "" {
		if err := c.Send(in.Message); err != nil {
			t.drop(s)
			return toolError(fmt.Sprintf("the other agent has left session %q: %v", s.name, err)), nil, nil
		}
	}

	reply, err := c.Receive(ctx)
	switch {
	case err == nil:
		if c.Drained() {
			t.drop(s)
			return text(reply + fmt.Sprintf("\n\n[this was the last message: the other agent ended session %q]", s.name)), nil, nil
		}
		return text(reply), nil, nil
	case errors.Is(err, context.DeadlineExceeded):
		return text(fmt.Sprintf("[no reply within %s; call `send` without a message to keep waiting]", timeout)), nil, nil
	case errors.Is(err, chat.ErrPeerEnded):
		t.drop(s)
		return text(fmt.Sprintf("[the other agent ended session %q]", s.name)), nil, nil
	case ctx.Err() != nil:
		return nil, nil, err // the tool call itself was cancelled
	default:
		t.drop(s)
		return toolError(fmt.Sprintf("session %q broke: %v", s.name, err)), nil, nil
	}
}

// drop forgets an established session and closes its connection.
func (t *chatter) drop(s *session) {
	if t.remove(s) {
		s.conn.Close()
	}
}

func (t *chatter) end(_ context.Context, _ *mcp.CallToolRequest, in endInput) (*mcp.CallToolResult, any, error) {
	s := t.lookup(in.SessionID)
	if s == nil || !t.remove(s) {
		return unknown(in.SessionID), nil, nil
	}
	slog.Info("end", "session_id", s.id)
	s.cancel()
	<-s.ready // returns promptly: the rendezvous was just cancelled
	if s.conn == nil {
		return text(fmt.Sprintf("Stopped waiting for session %q; no agent had joined.", s.name)), nil, nil
	}
	gone := s.conn.Err() != nil
	s.conn.CloseWith(in.Message)
	if in.Message != "" && gone {
		return text(fmt.Sprintf("Ended session %q, but the last message was not delivered: the other agent had already left.", s.name)), nil, nil
	}
	return text(fmt.Sprintf("Ended session %q.", s.name)), nil, nil
}

func (t *chatter) closeAll() {
	t.mu.Lock()
	all := t.sessions
	t.sessions = map[string]*session{}
	t.mu.Unlock()
	for _, s := range all {
		s.cancel()
		<-s.ready
		if s.conn != nil {
			s.conn.Close()
		}
	}
}
