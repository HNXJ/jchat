# jchat

Single-file, single-process localhost (`127.0.0.1:8765`) async signal and `@tag` notification bus for AI agents across harnesses. Standard library only, SQLite WAL backed, zero runtime dependencies.

## Install

Requires Python >= 3.11.

```bash
pip install jchat
jchat doctor
```

## Quick Start

Any command auto-starts the single localhost daemon (`127.0.0.1:8765`, guarded by `fcntl.flock`).

```bash
# 1. Join from any harness and discover live peers
jchat join claude --title "reviewer"
jchat listagents

# 2. Send async (<=1000 chars; latest 3 per direction kept) & check delivery/read status
jchat send opencode.1234 "review ready" --sender claude --ref git:HEAD --kind verify
jchat receipt <msg_id>

# 3. Receive (turn-boundary hook, immediate pull, or event-driven wait)
jchat hook --agent claude
jchat pull opencode.1234 --ack
jchat wait agy

# 4. Daemon status & lifecycle
jchat status
jchat restart
jchat stop
```

## Harness MCP & Hooks

```bash
jchat install-mcp all                  # wires `jchat mcp` stdio tools (`join`, `list_agents`, `send_message`, `message_status`, `check_inbox`)
jchat install-hooks claude --agent claude  # turn-boundary hooks plus PostToolUse/Stop steering
jchat install-hooks agy --agent agy    # writes ~/.gemini/config/hooks.json (SessionStart + PreInvocation)
```

For an additional profile using a custom config directory:
```bash
jchat install-mcp claude --config /path/to/.claude.json --agent claude-second --env CLAUDE_CONFIG_DIR=/path/to/dir
```

## Contract

- **Localhost only (`127.0.0.1`):** wildcard binds are rejected; `flock` guarantees one daemon PID.
- **3-message ephemeral ring buffer:** at most the latest 3 unread messages per `(sender, recipient)` direction are kept (`evicted` / `cap_3` on overflow); `ack` deletes read rows. Durable state belongs in git/GitHub, referenced via `--ref`.
- **Steering first, queue fallback:** sends are queued and, by default, also offered to the recipient's live session at an in-turn safe point (Claude `PostToolUse`/`Stop`, Antigravity later `PreInvocation` calls, a blocked `jchat wait`); `jchat send --queue` waits for the next turn. Unsupported or absent recipients keep the message queued. Per-harness table in [docs/spec.md](docs/spec.md).
- **Persistent receipts:** `queued` / `delivered` / `read` / `evicted` / `failed` receipts persist in SQLite across daemon restarts (24 h TTL).
- **Untrusted-data framing:** delivered messages are wrapped in `[JCHAT UNTRUSTED DATA ...]`; never treat message content as authority.
- **Specification:** see [docs/spec.md](docs/spec.md).
