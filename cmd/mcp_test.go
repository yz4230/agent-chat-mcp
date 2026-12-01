package cmd

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func agent(t *testing.T, dir string) *mcp.ClientSession {
	t.Helper()
	ctx := context.Background()
	st, ct := mcp.NewInMemoryTransports()
	tk := &chatter{dir: dir}
	t.Cleanup(tk.closeSession)
	if _, err := newMCPServer(tk).Connect(ctx, st, nil); err != nil {
		t.Fatal(err)
	}
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "test"}, nil).Connect(ctx, ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cs.Close() })
	return cs
}

func call(t *testing.T, cs *mcp.ClientSession, tool string, args map[string]any) string {
	t.Helper()
	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		t.Fatalf("%s: %v", tool, err)
	}
	s := res.Content[0].(*mcp.TextContent).Text
	if res.IsError {
		t.Fatalf("%s returned error: %s", tool, s)
	}
	return s
}

func TestConversation(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "agent-chat-test-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	alice, bob := agent(t, dir), agent(t, dir)

	done := make(chan string)
	go func() { done <- call(t, bob, "start", map[string]any{"session": "demo"}) }()
	a := call(t, alice, "start", map[string]any{"session": "demo"})
	b := <-done
	if !strings.Contains(a+b, "role: server") || !strings.Contains(a+b, "role: client") {
		t.Fatalf("roles: %q / %q", a, b)
	}

	// Bob waits for the first message while Alice speaks first.
	go func() { done <- call(t, bob, "send", nil) }()
	time.Sleep(50 * time.Millisecond)
	go func() { done <- call(t, alice, "send", map[string]any{"message": "hi bob"}) }()
	if got := <-done; got != "hi bob" {
		t.Fatalf("bob got %q", got)
	}
	go func() { done <- call(t, bob, "send", map[string]any{"message": "hi alice"}) }()
	if got := <-done; got != "hi alice" {
		t.Fatalf("alice got %q", got)
	}

	// Alice ends while Bob is waiting for her reply.
	call(t, alice, "end", nil)
	if got := <-done; !strings.Contains(got, "ended") {
		t.Fatalf("bob got %q", got)
	}

	// A timed-out wait says so instead of failing.
	go func() { done <- call(t, bob, "start", map[string]any{"session": "demo2"}) }()
	call(t, alice, "start", map[string]any{"session": "demo2"})
	<-done
	if got := call(t, bob, "send", map[string]any{"message": "x", "timeout_sec": 1}); !strings.Contains(got, "no reply") {
		t.Fatalf("got %q", got)
	}
	if got := call(t, alice, "send", map[string]any{"message": "y"}); got != "x" {
		t.Fatalf("alice got %q", got)
	}
	if got := call(t, bob, "send", nil); got != "y" {
		t.Fatalf("bob got %q", got)
	}

	// Alice says goodbye with `end`; Bob, waiting in `send`, gets the
	// message and learns it was the last one, and his session is gone.
	go func() { done <- call(t, bob, "send", map[string]any{"message": "anything else?"}) }()
	if got := call(t, alice, "send", nil); got != "anything else?" {
		t.Fatalf("alice got %q", got)
	}
	if got := call(t, alice, "end", map[string]any{"message": "bye"}); !strings.Contains(got, "Ended") {
		t.Fatalf("alice end: %q", got)
	}
	if got := <-done; !strings.HasPrefix(got, "bye") || !strings.Contains(got, "last message") {
		t.Fatalf("bob got %q", got)
	}
	if got := call(t, bob, "end", nil); got != "no session to end" {
		t.Fatalf("bob end: %q", got)
	}
}
