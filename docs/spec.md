# jchat 0.3.2 Specification

Single-file (`jchat.py`), single-process (`127.0.0.1:8765`), stdlib-only localhost bus for cross-harness session discovery, async signaling, persistent delivery/read receipts, daemon lifecycle (`stop`/`restart`), and stdio MCP bridging (`jchat mcp`).

## Design Rules
1. **One file, one process:** `jchat.py` holds the SQLite WAL store, localhost HTTP daemon, auto-start `flock` lock, graceful `stop`/`restart`, event waiter, hook runner, stdio MCP shim, and CLI. `ensure_running()` warns on stderr if the running daemon version differs from the CLI version.
2. **Localhost only:** only `127.0.0.1` / `localhost` binds are permitted; wildcard binds fail validation.
3. **Harness-independent discovery:** `POST /register`, `POST /unregister`, and `GET /sessions` (`jchat join`, `jchat leave`, `jchat listagents`) track live sessions across harnesses, pruned by PID liveness (with start-time PID-reuse protection) and TTL. Set `JCHAT_DISABLED=1` to bypass `jchat hook` and MCP `/register` cleanly in isolated subprocesses.
4. **3-message ephemeral ring buffer:** `POST /send` keeps at most the latest 3 queued messages per `(sender, recipient)` direction; older unread rows are deleted and recorded as `evicted` (`cap_3`). Durable work lives in git/GitHub referenced via `ref`.
5. **Persistent receipts & delete-on-read:** `ack` hard-deletes rows from `messages`; `receipts` persists in SQLite (`queued`, `delivered`, `read`, `evicted`, `failed`) across daemon restarts (24 h TTL).
6. **Untrusted-data framing:** `body <= 1000` chars, `ref <= 512` chars (no secrets). Delivered payloads are wrapped via `wrap_untrusted(msg)`.
7. **Steering-first delivery:** every send is queued first, so the queue is always the fallback. `delivery: "steer"` (default for `send`, `reply` and MCP `send_message`) also lets the recipient pick the message up at an in-turn safe point; `delivery: "queue"` (`jchat send --queue`) waits for the next turn boundary (SessionStart, UserPromptSubmit, Antigravity's first PreInvocation of a turn) or an explicit pull. The receipt stays `queued` until a recipient actually consumes the message; a steer pickup records `read` with reason `steered:hook:<Event>`. The send response names the expected route per target: `wait` (a blocked `jchat wait`), a steer label such as `hook` (a live session whose hook advertises `meta.steer`), or `queue` with `queue_requested`, `steer_unsupported` (live but no steer hook) or `no_live_session`. A route is a forecast, not a receipt. Rows stored before the `delivery` column existed migrate as `queue`.

| Harness | Steer point wired in jchat | Native API not yet wired | Otherwise |
|---|---|---|---|
| Claude Code | `PostToolUse` `additionalContext` (mid-turn); `Stop` `decision: block` (turn end, skipped when `stop_hook_active`) | MCP channels (`notifications/claude/channel`) can wake an idle session, but need a `--channels` launch flag | idle -> queue, taken at next SessionStart/UserPromptSubmit |
| Antigravity (`agy`) | `PreInvocation` with `invocationNum > 0` (`injectSteps`, before each later model call) | `PostInvocation` `force_continue`, `Stop` `decision: continue` | idle -> queue, taken at the next turn's first PreInvocation |
| Cursor | none | `postToolUse` `additional_context`, `stop` `followup_message` | queue (MCP `check_inbox`) |
| Copilot CLI | none | `postToolUse` `additionalContext`, `agentStop` block | queue |
| opencode | none | HTTP `POST /api/session/{id}/prompt` `delivery: steer` (needs the service password) | queue |
| any `jchat wait` | the blocked waiter returns at once (`wait`) | n/a | queue |

## HTTP Endpoints (`127.0.0.1`)
- `GET /health` -> `{"ok": true, "version": "0.3.2", "node": "localhost", "pid": int}`
- `GET /status` -> `{"node": "localhost", "version": "0.3.2", "pid": int, "queue_depth": int, "online_agents": [...], "alive_sessions": [...], "agents": [...], "sessions": [...]}`
- `GET /sessions` -> `{"sessions": [...]}`
- `POST /register` / `POST /unregister` -> register or remove a cross-harness session
- `GET /wait?agent=<name>&also=<name,...>&timeout=<sec>&limit=<int>&ack=<0|1>` -> `{"messages": [...]}` (`limit` caps the total across `agent` and `also`, `agent` first)
- `POST /send` `{sender, recipient, body, kind?, ref?, priority?, ttl_s?, dedup_key?, reply_to?, require_online?, require_alive?, delivery?}` -> `{"id": str, "ids": [...], "delivered_to": [...], "evicted": [...], "status": "queued", "reason": "", "delivery": "steer"|"queue", "steer": [{"target": str, "route": str, "reason": str}, ...]}`
- `POST /pull` `{agent, limit?, priority?, lease_s?, ack?, delivery?, steered_by?}` -> `{"messages": [...]}` (`delivery` restricts to one mode; `steered_by` labels the read receipt `steered:<label>`; CLI `jchat pull --also` pulls multiple inboxes in order)
- `POST /ack` `{id, agent}` -> `{"id": str, "status": "read", "deleted": bool}`
- `GET /receipt/<id>` -> `{"id": str, "status": str, "reason": str, "sender": str, "recipient": str, "reply_to": str, "reply_target": str, "ts": float}`
