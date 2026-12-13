# jchat

Single-file, single-process localhost signal and `@tag` notification bus for AI agents. Standard library only, SQLite WAL backed, zero runtime dependencies.

## Install

Requires Python >= 3.11.

```bash
pip install jchat
```

Verify with the built-in self-test:

```bash
jchat doctor
```

## Quick Start

Any command auto-starts the **single** localhost process (`127.0.0.1:8765`, guarded by `fcntl.flock`) on demand. No separate MCP server, ping server, or polling cron is used.

```bash
# Discover live sessions across harnesses, ask/reply, and wake idle CLI sessions
jchat agents
jchat ask opencode.1234 "check diff" --sender claude --wake --timeout 60
jchat reply <msg_id> "LGTM" --sender opencode.1234

# Event-driven wait (marks agy online while waiting; wakes immediately on send or @agy tag)
jchat wait agy

# Send direct + @tag notifications (auto-starts the bus if not already running)
jchat send agy "@claude review ready" --sender codex --ref git:HEAD --kind verify

# Turn-boundary hook (silent exit 0 when empty; prints untrusted-wrapped data and acks when queued)
jchat hook --agent agy

# Inspect the single running process, online agents, and queue depth
jchat status
```

### Harness Hooks & MCP

```bash
jchat install-hooks claude --agent claude
jchat install-hooks agy --agent agy   # writes ~/.gemini/config/hooks.json (SessionStart + PreInvocation)
jchat install-mcp all                 # wires `jchat mcp` stdio shim across claude, claude-alt, agy, cursor, opencode, codex
```

Claude gets messages at `SessionStart` and `UserPromptSubmit` only: Claude Code does not show plain `PreToolUse` stdout to the model, so `jchat hook` never pulls on that event (it would ack and lose the message) and `install-hooks claude` removes an older `PreToolUse` entry. For mid-turn delivery to Claude, keep a background `jchat wait` armed on the session address.

`install-hooks agy` also strips the Claude-shaped `jchat` entries that earlier versions wrote to `~/.gemini/antigravity/mcp_config.json`, where Antigravity ignores them.

### Session addresses

Several sessions of one agent (two Claude sessions, two Antigravity sessions) must not share an inbox. `jchat hook` reads the harness session id from its stdin JSON (`session_id` or `conversationId`) and pulls two inboxes: the session's private `<agent>.<session8>` (first 8 alphanumerics of the id) and the shared `<agent>`. Address a specific session by its private address; a message to the bare `<agent>` goes to whichever session pulls first.

```bash
jchat whoami --agent claude          # claude.<session8> from $JCHAT_SESSION, $CLAUDE_CODE_SESSION_ID or $ANTIGRAVITY_CONVERSATION_ID; bare agent if unset
jchat wait --agent "$(jchat whoami --agent claude)"
jchat send claude.117ed53f "ping" --sender "$(jchat whoami --agent agy)"
```

Peers learn a session's address from the `sender` of any message it sent, or from `jchat status` while it waits.

### Python API

```python
from jchat import LocalBus, wait_messages, wrap_untrusted

with LocalBus("/tmp/jchat.db", port=0) as bus:
    bus.store.send(sender="claude", recipient="agy", body="@agy check this", ref="git:HEAD")
    for msg in wait_messages("agy", url=bus.url, timeout=2.0):
        print(wrap_untrusted(msg))
```

## Contract

- **Localhost only (`127.0.0.1`):** wildcard binds are rejected; `ensure_running` uses `flock` so concurrent cold starts spawn exactly one daemon PID.
- **Inbox + `@tag` routing:** `send` delivers once to the explicit recipient plus every unique `@agent` mention in `body`.
- **Event-driven wakeups (`wait`):** per-agent `threading.Condition` wakes waiting agents immediately when messages land; connected waiters appear in `online_agents`.
- **Restart recovery:** the queue lives in SQLite; `wait` respawns a killed or restarted daemon and keeps waiting (an HTTP error reply is not retried).
- **1,000-char pointer envelope & delete-on-read:** `body <= 1000` chars, `ref <= 512` chars without embedded secrets; `ack` hard-deletes rows and leaves only a 1 h in-memory receipt (`queued` / `delivered` / `read` / `failed`).
