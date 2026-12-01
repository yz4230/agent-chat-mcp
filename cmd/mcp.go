package cmd

import (
	"context"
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

		t := &chatter{dir: chat.DefaultDir()}
		defer t.closeSession()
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
		Instructions: "Talk 1:1 with another agent. Both agents call `start` with the same session name; " +
			"then they take turns with `send`, which delivers a message and waits for the reply. " +
			"Call `end` when the conversation is over.",
	})

	mcp.AddTool(server, &mcp.Tool{
		Name: "start",
		Description: "Start a 1:1 session with another agent that calls `start` with the same session name. " +
			"Blocks until the other agent joins. Agree on who speaks first beforehand: the first speaker calls " +
			"`send` with a message; the other calls `send` without a message to wait for it.",
	}, t.start)

	mcp.AddTool(server, &mcp.Tool{
		Name: "send",
		Description: "Send a message to the other agent and wait for its reply. Omit `message` to only wait " +
			"(e.g. to receive the first message, or a reply that timed out earlier). On timeout the reply " +
			"is not lost: call `send` again without a message to keep waiting.",
	}, t.send)

	mcp.AddTool(server, &mcp.Tool{
		Name: "end",
		Description: "End the current session, optionally with a last message (e.g. a closing remark) that needs no reply. " +
			"Use this instead of `send` for your final words. The other agent receives the message together with a notice that the session ended.",
	}, t.end)

	return server
}

// chatter holds this agent's single session.
type chatter struct {
	dir string

	mu       sync.Mutex
	conn     *chat.Conn
	name     string
	starting bool
}

type startInput struct {
	Session    string `json:"session" jsonschema:"session name shared with the other agent: 1-64 characters of [A-Za-z0-9_.-]"`
	TimeoutSec int    `json:"timeout_sec,omitempty" jsonschema:"seconds to wait for the other agent to join (default 600)"`
}

type sendInput struct {
	Message    string `json:"message,omitempty" jsonschema:"message to send; omit to only wait for the next message"`
	TimeoutSec int    `json:"timeout_sec,omitempty" jsonschema:"seconds to wait for the reply (default 1800)"`
}

type endInput struct {
	Message string `json:"message,omitempty" jsonschema:"optional last message (e.g. a closing remark) delivered before the session ends; no reply is awaited"`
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

func (t *chatter) start(ctx context.Context, _ *mcp.CallToolRequest, in startInput) (*mcp.CallToolResult, any, error) {
	t.mu.Lock()
	if t.conn != nil {
		name := t.name
		t.mu.Unlock()
		return toolError(fmt.Sprintf("already in session %q; call `end` first", name)), nil, nil
	}
	if t.starting {
		t.mu.Unlock()
		return toolError("another `start` is in progress"), nil, nil
	}
	t.starting = true
	t.mu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, timeoutOr(in.TimeoutSec, defaultStartTimeout))
	defer cancel()
	conn, role, err := chat.Rendezvous(ctx, t.dir, in.Session)

	t.mu.Lock()
	defer t.mu.Unlock()
	t.starting = false
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return toolError(fmt.Sprintf("no agent joined session %q before the timeout", in.Session)), nil, nil
		}
		return toolError(fmt.Sprintf("start failed: %v", err)), nil, nil
	}
	t.conn, t.name = conn, in.Session
	slog.Info("session started", "session", in.Session, "role", role)
	return text(fmt.Sprintf("Connected to the other agent in session %q (role: %s).", in.Session, role)), nil, nil
}

func (t *chatter) current() (*chat.Conn, string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.conn, t.name
}

func (t *chatter) drop(c *chat.Conn) {
	t.mu.Lock()
	if t.conn == c {
		t.conn, t.name = nil, ""
	}
	t.mu.Unlock()
	c.Close()
}

func (t *chatter) send(ctx context.Context, _ *mcp.CallToolRequest, in sendInput) (*mcp.CallToolResult, any, error) {
	c, name := t.current()
	if c == nil {
		return toolError("no session; call `start` first"), nil, nil
	}
	if in.Message != "" {
		if err := c.Send(in.Message); err != nil {
			t.drop(c)
			return toolError(fmt.Sprintf("the other agent has left session %q: %v", name, err)), nil, nil
		}
	}

	timeout := timeoutOr(in.TimeoutSec, defaultSendTimeout)
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	reply, err := c.Receive(ctx)
	switch {
	case err == nil:
		if c.Drained() {
			t.drop(c)
			return text(reply + fmt.Sprintf("\n\n[this was the last message: the other agent ended session %q]", name)), nil, nil
		}
		return text(reply), nil, nil
	case errors.Is(err, context.DeadlineExceeded):
		return text(fmt.Sprintf("[no reply within %s; call `send` without a message to keep waiting]", timeout)), nil, nil
	case errors.Is(err, chat.ErrPeerEnded):
		t.drop(c)
		return text(fmt.Sprintf("[the other agent ended session %q]", name)), nil, nil
	case ctx.Err() != nil:
		return nil, nil, err // the tool call itself was cancelled
	default:
		t.drop(c)
		return toolError(fmt.Sprintf("session %q broke: %v", name, err)), nil, nil
	}
}

func (t *chatter) end(_ context.Context, _ *mcp.CallToolRequest, in endInput) (*mcp.CallToolResult, any, error) {
	c, name := t.current()
	if c == nil {
		return text("no session to end"), nil, nil
	}
	gone := c.Err() != nil
	t.mu.Lock()
	if t.conn == c {
		t.conn, t.name = nil, ""
	}
	t.mu.Unlock()
	c.CloseWith(in.Message)
	if in.Message != "" && gone {
		return text(fmt.Sprintf("Ended session %q, but the last message was not delivered: the other agent had already left.", name)), nil, nil
	}
	return text(fmt.Sprintf("Ended session %q.", name)), nil, nil
}

func (t *chatter) closeSession() {
	if c, _ := t.current(); c != nil {
		t.drop(c)
	}
}
