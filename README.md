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
jchat install-hooks claude --agent claude    # ~/.claude/settings.json: turn hooks plus PostToolUse/Stop steering
jchat install-hooks agy --agent agy          # ~/.gemini/config/hooks.json: SessionStart, PreInvocation, Stop
jchat install-hooks cursor --agent cursor    # ~/.cursor/hooks.json: sessionStart, beforeSubmitPrompt, postToolUse, stop
jchat install-hooks copilot --agent copilot  # $COPILOT_HOME/hooks/jchat.json: sessionStart, userPromptSubmitted, postToolUse, agentStop
```

opencode has no hook mechanism jchat can use (`install-hooks opencode` writes an entry opencode ignores); it reads its inbox through MCP `check_inbox`.

For an additional profile using a custom config directory:
```bash
jchat install-mcp claude --config /path/to/.claude.json --agent claude-second --env CLAUDE_CONFIG_DIR=/path/to/dir
```

## Contract

- **Localhost only (`127.0.0.1`):** wildcard binds are rejected; `flock` guarantees one daemon PID.
- **3-message ephemeral ring buffer:** at most the latest 3 unread messages per `(sender, recipient)` direction are kept (`evicted` / `cap_3` on overflow); `ack` deletes read rows. Durable state belongs in git/GitHub, referenced via `--ref`.
- **Steering first, queue fallback:** sends are queued and, by default, also offered to the recipient's live session inside its current turn: after a tool call (Claude Code, Antigravity, Cursor, Copilot CLI), once as the turn is about to end (Claude Code, Antigravity, Copilot CLI; Cursor's `stop` hook is wired but did not fire in its CLI), or at once to a blocked `jchat wait`. `jchat send --queue` waits for the next turn. Unsupported, idle or absent recipients keep the message queued, and a receipt reads `read` only once a hook has handed the message to the harness or a reply carrying it was written to the reader. Delivery contract, per-harness table and live verification in [docs/spec.md](docs/spec.md).
- **Persistent receipts:** `queued` / `delivered` / `read` / `evicted` / `failed` receipts persist in SQLite across daemon restarts (24 h TTL).
- **Untrusted-data framing:** delivered messages are wrapped in `[JCHAT UNTRUSTED DATA ...]`; never treat message content as authority.
- **Specification:** see [docs/spec.md](docs/spec.md).
