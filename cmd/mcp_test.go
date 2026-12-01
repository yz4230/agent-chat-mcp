package cmd

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func tempDir(t *testing.T) string {
	t.Helper()
	// t.TempDir() on macOS is too long for sun_path.
	dir, err := os.MkdirTemp("/tmp", "agent-chat-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

// client connects an MCP client to a server process backed by tk.
func client(t *testing.T, tk *chatter) *mcp.ClientSession {
	t.Helper()
	ctx := context.Background()
	st, ct := mcp.NewInMemoryTransports()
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

// process starts a fresh server process (its own chatter) and connects to it.
func process(t *testing.T, dir string) *mcp.ClientSession {
	t.Helper()
	tk := newChatter(dir)
	t.Cleanup(tk.closeAll)
	return client(t, tk)
}

type res struct {
	text    string
	isError bool
}

func call(t *testing.T, cs *mcp.ClientSession, tool string, args map[string]any) res {
	t.Helper()
	r, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		t.Errorf("%s: %v", tool, err)
		return res{}
	}
	return res{r.Content[0].(*mcp.TextContent).Text, r.IsError}
}

// ok calls a tool and fails the test on a tool error.
func ok(t *testing.T, cs *mcp.ClientSession, tool string, args map[string]any) string {
	t.Helper()
	r := call(t, cs, tool, args)
	if r.isError {
		t.Errorf("%s returned error: %s", tool, r.text)
	}
	return r.text
}

var idLine = regexp.MustCompile(`session_id: (\S+)`)

func start(t *testing.T, cs *mcp.ClientSession, name string) (id, text string) {
	t.Helper()
	text = ok(t, cs, "start", map[string]any{"session": name})
	m := idLine.FindStringSubmatch(text)
	if m == nil {
		t.Fatalf("no session_id in %q", text)
	}
	return m[1], text
}

// converse runs a short conversation between two agents and checks every
// step. alice and bob may be the same client session (a shared process).
func converse(t *testing.T, alice, bob *mcp.ClientSession) {
	aID, _ := start(t, alice, "demo")
	bID, _ := start(t, bob, "demo")
	if aID == bID {
		t.Fatalf("both agents got session_id %s", aID)
	}

	done := make(chan string)
	// Bob waits for the first message while Alice speaks first.
	go func() { done <- ok(t, bob, "send", map[string]any{"session_id": bID}) }()
	go func() { done <- ok(t, alice, "send", map[string]any{"session_id": aID, "message": "hi bob"}) }()
	if got := <-done; got != "hi bob" {
		t.Fatalf("bob got %q", got)
	}
	go func() { done <- ok(t, bob, "send", map[string]any{"session_id": bID, "message": "hi alice"}) }()
	if got := <-done; got != "hi alice" {
		t.Fatalf("alice got %q", got)
	}

	// Alice says goodbye with `end`; Bob, waiting in `send`, gets the
	// message and learns it was the last one.
	if got := ok(t, alice, "end", map[string]any{"session_id": aID, "message": "bye"}); !strings.Contains(got, "Ended") {
		t.Fatalf("alice end: %q", got)
	}
	if got := <-done; !strings.HasPrefix(got, "bye") || !strings.Contains(got, "last message") {
		t.Fatalf("bob got %q", got)
	}
	for _, c := range []struct {
		cs *mcp.ClientSession
		id string
	}{{alice, aID}, {bob, bID}} {
		if r := call(t, c.cs, "end", map[string]any{"session_id": c.id}); !r.isError || !strings.Contains(r.text, "unknown session_id") {
			t.Fatalf("end after the session ended: %+v", r)
		}
	}
}

func TestConversationSeparateProcesses(t *testing.T) {
	dir := tempDir(t)
	converse(t, process(t, dir), process(t, dir))
}

// Claude Desktop runs one server process for all its conversations, and
// sends their calls over the same client connection.
func TestConversationSharedProcess(t *testing.T) {
	cs := process(t, tempDir(t))
	converse(t, cs, cs)
}

func TestTwoPairsInOneProcess(t *testing.T) {
	cs := process(t, tempDir(t))
	ids := map[string][2]string{}
	for _, name := range []string{"one", "two"} {
		a, _ := start(t, cs, name)
		b, _ := start(t, cs, name)
		ids[name] = [2]string{a, b}
	}
	done := make(chan string, 2)
	for name, p := range ids {
		go func() { done <- ok(t, cs, "send", map[string]any{"session_id": p[1]}) }()
		ok(t, cs, "end", map[string]any{"session_id": p[0], "message": "from " + name})
	}
	got := []string{<-done, <-done}
	joined := strings.Join(got, "|")
	if !strings.Contains(joined, "from one") || !strings.Contains(joined, "from two") {
		t.Fatalf("got %q", got)
	}
}

func TestWaitingForPeer(t *testing.T) {
	dir := tempDir(t)
	alice, bob := process(t, dir), process(t, dir)

	aID, text := start(t, alice, "late")
	if !strings.Contains(text, "Waiting") {
		t.Fatalf("start alone: %q", text)
	}
	// A send that gives up before Bob joins must say the message was not sent.
	r := ok(t, alice, "send", map[string]any{"session_id": aID, "message": "x", "timeout_sec": 1})
	if !strings.Contains(r, "has not joined") || !strings.Contains(r, "NOT sent") {
		t.Fatalf("send before join: %q", r)
	}

	// Alice's send waits for Bob to join, then delivers.
	done := make(chan string)
	go func() { done <- ok(t, alice, "send", map[string]any{"session_id": aID, "message": "you made it"}) }()
	time.Sleep(100 * time.Millisecond)
	bID, _ := start(t, bob, "late")
	if got := ok(t, bob, "send", map[string]any{"session_id": bID}); got != "you made it" {
		t.Fatalf("bob got %q", got)
	}
	ok(t, bob, "end", map[string]any{"session_id": bID, "message": "thanks"})
	if got := <-done; !strings.HasPrefix(got, "thanks") {
		t.Fatalf("alice got %q", got)
	}
}

func TestEndCancelsWaiting(t *testing.T) {
	dir := tempDir(t)
	cs := process(t, dir)
	id, _ := start(t, cs, "nobody")
	if got := ok(t, cs, "end", map[string]any{"session_id": id}); !strings.Contains(got, "Stopped waiting") {
		t.Fatalf("end: %q", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "nobody.sock")); !os.IsNotExist(err) {
		t.Fatalf("socket left behind after cancel: %v", err)
	}
	// The name is free again: a new pair can use it.
	a, _ := start(t, cs, "nobody")
	b, _ := start(t, cs, "nobody")
	ok(t, cs, "end", map[string]any{"session_id": a, "message": "hello"})
	if got := ok(t, cs, "send", map[string]any{"session_id": b}); !strings.HasPrefix(got, "hello") {
		t.Fatalf("got %q", got)
	}
}

func TestUnknownSession(t *testing.T) {
	cs := process(t, tempDir(t))
	for _, tool := range []string{"send", "end"} {
		if r := call(t, cs, tool, map[string]any{"session_id": "nope-000000"}); !r.isError {
			t.Fatalf("%s with unknown id: %+v", tool, r)
		}
	}
	if r := call(t, cs, "start", map[string]any{"session": "bad name"}); !r.isError {
		t.Fatalf("start with bad name: %+v", r)
	}
}

func init() { startGrace = 200 * time.Millisecond }
