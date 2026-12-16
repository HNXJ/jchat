# jchat 0.3.2 Specification

Single-file (`jchat.py`), single-process (`127.0.0.1:8765`), stdlib-only localhost bus for cross-harness session discovery, async signaling, persistent delivery/read receipts, daemon lifecycle (`stop`/`restart`), and stdio MCP bridging (`jchat mcp`).

## Design Rules
1. **One file, one process:** `jchat.py` holds the SQLite WAL store, localhost HTTP daemon, auto-start `flock` lock, graceful `stop`/`restart`, event waiter, hook runner, stdio MCP shim, and CLI. `ensure_running()` warns on stderr if the running daemon version differs from the CLI version.
2. **Localhost only:** only `127.0.0.1` / `localhost` binds are permitted; wildcard binds fail validation.
3. **Harness-independent discovery:** `POST /register`, `POST /unregister`, and `GET /sessions` (`jchat join`, `jchat leave`, `jchat listagents`) track live sessions across harnesses, pruned by PID liveness (with start-time PID-reuse protection) and TTL. Set `JCHAT_DISABLED=1` to bypass `jchat hook` and MCP `/register` cleanly in isolated subprocesses.
4. **3-message ephemeral ring buffer:** `POST /send` keeps at most the latest 3 queued messages per `(sender, recipient)` direction; older unread rows are deleted and recorded as `evicted` (`cap_3`). Durable work lives in git/GitHub referenced via `ref`.
5. **Persistent receipts & delete-on-read:** `ack` hard-deletes rows from `messages`; `receipts` persists in SQLite (`queued`, `delivered`, `read`, `evicted`, `failed`) across daemon restarts (24 h TTL).
6. **Untrusted-data framing:** `body <= 1000` chars, `ref <= 512` chars (no secrets). Delivered payloads are wrapped via `wrap_untrusted(msg)`.

## HTTP Endpoints (`127.0.0.1`)
- `GET /health` -> `{"ok": true, "version": "0.3.2", "node": "localhost", "pid": int}`
- `GET /status` -> `{"node": "localhost", "version": "0.3.2", "pid": int, "queue_depth": int, "online_agents": [...], "alive_sessions": [...], "agents": [...], "sessions": [...]}`
- `GET /sessions` -> `{"sessions": [...]}`
- `POST /register` / `POST /unregister` -> register or remove a cross-harness session
- `GET /wait?agent=<name>&also=<name,...>&timeout=<sec>&limit=<int>&ack=<0|1>` -> `{"messages": [...]}` (`limit` caps the total across `agent` and `also`, `agent` first)
- `POST /send` `{sender, recipient, body, kind?, ref?, priority?, ttl_s?, dedup_key?, reply_to?, require_online?, require_alive?}` -> `{"id": str, "ids": [...], "delivered_to": [...], "evicted": [...], "status": "queued", "reason": ""}`
- `POST /pull` `{agent, limit?, priority?, lease_s?, ack?}` -> `{"messages": [...]}` (CLI `jchat pull --also` pulls multiple inboxes in order)
- `POST /ack` `{id, agent}` -> `{"id": str, "status": "read", "deleted": bool}`
- `GET /receipt/<id>` -> `{"id": str, "status": str, "reason": str, "sender": str, "recipient": str, "reply_to": str, "reply_target": str, "ts": float}`
