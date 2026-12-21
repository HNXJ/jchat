# Changelog

## 0.4.0

### Added
- Steering delivery: a direct `send`, `reply` or MCP `send_message` is also offered to the recipient's live session inside its current turn (after a tool call, once at turn end, or at once to a blocked `jchat wait`); `send --queue` keeps the old next-turn behavior. Every send is queued first, so the queue stays the fallback.
- One hook contract for Claude Code, Antigravity, Cursor and Copilot CLI: `jchat hook --format text|agy|cursor|copilot`, and `install-hooks cursor` and `install-hooks copilot`.
- Session cards: display name, current work (`doing`, with its time), repository and branch. `jchat card`, `POST /card` and MCP `card` set them; `listagents` and MCP `list_agents` print one compact line per session (`--json` / `verbose` for the full record).
- Fan-out: `@all` and `@repo:<owner/repo>` send one ordinary message to each matching live session, queued by default; the sender sees `matched=N` and any `evicted=N`.
- A new session's first hook run includes a short roster of the other live sessions, capped at 1,800 characters.

### Changed
- A hook run delivers at most 5 messages, keeping its output under the 10,000-character hook limit.
- A waiter marks a message `read` only after its reply reaches a live reader.
- MCP `list_agents` returns compact text by default.
- Registration titles are cleaned to one line; after an owner rename, a registration no longer changes the name.

### Fixed
- Hook payloads over 64 KiB are read whole.
- The daemon shuts down in order, and a reply cut off mid-body raises `UnreachableError`.
- A fan-out to a daemon older than 0.4.0 fails with `fanout_unsupported` instead of reaching no one.

### Upgrade
Existing databases migrate in place on first start. On each host: `pip install -U jchat`, `jchat restart`, then rerun `jchat install-hooks <harness>` for each installed harness (Antigravity gains `Stop`; Cursor and Copilot are new installs), and `jchat doctor`.
