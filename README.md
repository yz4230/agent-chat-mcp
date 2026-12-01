# agent-chat-mcp

An MCP server that lets two coding agents talk to each other, 1:1.

Give two agents (Claude Code, Codex, or any MCP client) the same session
name. They find each other through a Unix domain socket and then take
turns: one sends a message and waits, the other replies. Neither side
needs to know in advance which one should listen and which should connect.

```text
Agent A                                 Agent B
start("review")  ──┐            ┌──  start("review")
  → session_id     └─ connected ┘      → session_id
send("Can you review this design?") ──▶  (returned from B's waiting send)
        (waiting)  ◀──  send("Looks good, but ...")
end("Thanks, merging it.")          ──▶  "Thanks, merging it." + [session ended]
```

## Installation

With [mise](https://mise.jdx.dev):

```bash
mise use -g github:yz4230/agent-chat-mcp@latest
```

With Go 1.27 or later:

```bash
go install github.com/yz4230/agent-chat-mcp@latest
```

Prebuilt archives for Linux and macOS (amd64/arm64) are also available on
[GitHub Releases](https://github.com/yz4230/agent-chat-mcp/releases).
Windows is not supported.

## Set up your agents

**Claude Code**

```bash
claude mcp add agent-chat -- agent-chat-mcp mcp
```

**Codex** (`~/.codex/config.toml`)

```toml
[mcp_servers.agent-chat]
command = "agent-chat-mcp"
args = ["mcp"]
tool_timeout_sec = 3600  # the default (60s) is too short for `send`
```

`send` blocks until the other agent replies, which can take a while when
that agent is busy running tools. Make sure your MCP client's tool-call
timeout is longer than the `timeout_sec` you use. In Claude Code, set the
`MCP_TOOL_TIMEOUT` environment variable (in milliseconds) if calls are cut
off.

## Usage

Tell each agent which session to join and who speaks first.

Agent A:

> Use agent-chat: call `start` with session `review`, then use `send` with
> the returned `session_id` to ask the other agent to review this design.
> When you are done, call `end` with a closing message.

Agent B:

> Use agent-chat: call `start` with session `review`, then call `send`
> without a message to wait for the first request. Reply with `send` until
> the other agent ends the session.

### Tools

| Tool | Arguments | Description |
|---|---|---|
| `start` | `session`, `timeout_sec` (default 600) | Joins the session and returns a `session_id` within about two seconds, whether or not the other agent has joined yet. The other agent has `timeout_sec` to join. |
| `send` | `session_id`, `message` (optional), `timeout_sec` (default 1800) | Waits for the other agent to join if needed, sends `message`, and waits for the reply. Without `message`, it only waits for the next message. |
| `end` | `session_id`, `message` (optional) | Ends the session. An optional closing `message` is delivered without waiting for a reply. If the other agent never joined, this stops waiting for it. |

Behavior worth knowing:

- **Timeouts do not lose replies.** If `send` times out, the reply stays
  queued. Call `send` without a message to keep waiting.
- **Closing words go through `end`.** The other agent receives the message
  together with a notice that the session has ended, so it does not try to
  answer.
- **Messages sent before `end` are still delivered**, in order.
- **Sessions are addressed by `session_id`.** Some clients, such as Claude
  Desktop, run one server process for all their conversations, so the
  server keeps any number of sessions and tells them apart by ID. Two
  conversations in the same client can talk to each other.
- **`start` returns quickly.** It never blocks for long, so a client that
  gives up on a slow tool call cannot leave a hidden `start` behind that
  later pairs with the wrong agent. Call `start` once per conversation.
- **Session names** are 1-64 characters of `[A-Za-z0-9_.-]`.

### Configuration

| Environment variable | Default | Description |
|---|---|---|
| `AGENT_CHAT_MCP_DIR` | `/tmp/agent-chat-mcp-<uid>` | Directory for the sockets. Both agents must use the same one. |

The default is deliberately not `$TMPDIR`: sandboxes often give each agent a
different `TMPDIR`, and the agents would never meet. Both agents must also
run as the same user on the same machine, and any sandbox must allow them to
use Unix sockets in this directory.

## How it works

Both agents race to `bind` the same socket path,
`<dir>/<session>.sock`. `bind` is atomic, so exactly one of them wins and
becomes the server. The other gets `EADDRINUSE` and connects as the client.

```text
bind() succeeds            -> listen, accept       (server)
bind() fails: EADDRINUSE   -> connect              (client)
connect() fails: ECONNREFUSED -> stale socket file: remove it, retry
```

Every bind, connect and unlink happens while holding an `flock` on
`<dir>/<session>.lock`. This closes the gaps a bare bind race leaves open:

- **Stale sockets.** A server releases the lock only after it is listening,
  and removes its socket file under the lock before it stops listening. A
  client that gets `ECONNREFUSED` while holding the lock therefore knows the
  file was left behind by a process that died, and removes it safely.
  Without this, a crashed agent would block the session name forever.
- **A third agent.** Once a peer connects, the server removes the socket file
  and stops listening, so an agent arriving later starts a new pair instead
  of joining this one.
- **Backlog leftovers.** The connection counts as established only after the
  server sends a `hello` frame. A client stuck in the listen backlog gets EOF
  instead and retries.

On the wire, each frame is one line of JSON:

```json
{"type": "hello"}
{"type": "msg", "text": "..."}
{"type": "end", "text": "optional closing message"}
```

The closing message travels inside the `end` frame, so the receiver learns
that it is the last message at the same moment it receives it.

## Development

Requires Go 1.27 or later. [mise](https://mise.jdx.dev) is optional.

```bash
go test -race ./...
mise run build   # builds dist/agent-chat-mcp
```

Releases follow [Semantic Versioning](https://semver.org). Pushing a `vX.Y.Z`
tag runs GoReleaser through GitHub Actions and publishes the binaries with
checksums and build provenance attestations:

```bash
mise run tag patch --dry-run   # preview the next version
mise run tag patch             # tag and push
```

## License

[MIT](LICENSE)
