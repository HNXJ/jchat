# Changelog

## 0.5.0

### Added
- `send` says when nobody live reads a recipient: a `note` in the response, printed on stderr by the CLI.
- `GET /sessions` marks `superseded` sessions: quiet for over an hour while their process has a newer session, or without a tracked process.

### Changed
- Hooks run in about 40 ms instead of 100 to 120 ms (Python 3.15, measured on one loaded host): the client uses a plain socket instead of `urllib.request`, and imports load only when needed. `http_proxy` no longer applies to the bus.
- Fan-out skips superseded sessions, and they leave the registry after 24 h unless the owner renamed them.
- A queue-mode send to an address nobody live reads reports the route reason `no_live_session` instead of `queue_requested`.
- `jchat reply` to an unknown message id fails with `unknown_message` instead of queueing to the id.
- `JCHAT_URL` and `--url` accept only a loopback host with optional `http://` and port; a path or other scheme is refused.

### Fixed
- A hook, `pull --ack`, `wait` or MCP `check_inbox` that dies before its output is written no longer loses the messages: they are marked `read` only after the output is flushed, and are delivered again with the same id otherwise.
- `@agy.` in a body sends to `agy`, not `agy.` (a tag now ends in a letter or digit); `@all` and `@repo:` in a body no longer queue to a dead inbox.
- Receipts: an expired message reads `failed` (`ttl_expired`) at once, and a displaced or expired one is no longer reported as `queued` after a waiter disconnects.
- Any spelling of the untrusted-data frame inside a body is broken up, not only the exact closing tag.

### Upgrade
`pip install -U jchat`, then `jchat restart`. Hooks and MCP entries need no change. 0.4.1 clients and daemons work with 0.5.0 ones.

## 0.4.1

### Changed
- `jchat install-hooks opencode` refuses: opencode drops a `hooks` key, so the entry never ran. Run `jchat install-mcp opencode` and read the inbox through MCP `check_inbox`. `install-hooks opencode --remove` still cleans entries 0.4.0 and earlier wrote.

### Fixed
- `jchat install-hooks <harness>` without `--agent` names sessions after the harness (`claude.*`, `agy.*`) instead of `agent.*`.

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
- CLI `listagents` and MCP `list_agents` print one compact line per session by default; scripts that parse the old output should use `--json`.
- Registration titles are cleaned to one line; after an owner rename, a registration no longer changes the name.

### Fixed
- Hook payloads over 64 KiB are read whole.
- The daemon shuts down in order, and a reply cut off mid-body raises `UnreachableError`.
- `@all` sent to a daemon older than 0.4.0 fails with `fanout_unsupported` instead of silently queueing to a literal `all` inbox (an old daemon rejects `@repo:` as an invalid name).

### Upgrade
Existing databases migrate in place on first start. A 0.3.x client works against a 0.4.0 daemon; a 0.4.0 client against a 0.3.x daemon gets a clear error for `card` and `@all`. On each host: `pip install -U jchat`, `jchat restart`, then rerun `jchat install-hooks <harness> --agent <harness>` for each installed harness (Antigravity gains `Stop`; Cursor and Copilot are new installs), and `jchat doctor`.
