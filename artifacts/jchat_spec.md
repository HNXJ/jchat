# jchat 0.3.0 Specification

Single-file (`jchat.py`), single-process (`127.0.0.1:8765`), stdlib-only localhost bus for agent signaling, `@tag` delivery, cross-harness session discovery, correlated `ask`/`reply`, optional resume-wake, and stdio MCP bridging (`jchat mcp`).

## Design Rules
1. **One file, one process:** `jchat.py` holds the SQLite WAL store, localhost HTTP daemon, auto-start `flock` lock, event waiter, hook runner, stdio MCP shim, wake adapters, and CLI. `ensure_running` spawns at most one background daemon per `(state_dir, port)`.
2. **Localhost only:** only `127.0.0.1` / `localhost` binds are permitted; wildcard binds fail validation.
3. **Inbox + `@tag` routing:** `POST /send` delivers to the explicit recipient (leading `@` optional) and every unique `@name` tag in `body`.
4. **Live session directory & wakeups:** `GET /wait` blocks on a per-agent `threading.Condition` (`online: true` while waiting); `POST /register` tracks live sessions across harnesses (`sessions` table, pruned by PID/TTL); `POST /wake` dispatches native resume for idle CLI sessions (`claude`, `opencode`, `cursor`, `codex`).
5. **Untrusted-data framing & 1,000-char contract:** `body <= 1000` chars, `ref <= 512` chars (no newlines or tokens/secrets). Delivered payloads are wrapped via `wrap_untrusted(msg)`.
6. **Delete-on-read ephemerality:** `ack` hard-deletes rows (`DELETE FROM messages WHERE id = ? AND recipient = ?`), keeping only a 1 h in-memory body-less receipt (including `reply_target` for `reply`).

## HTTP Endpoints (`127.0.0.1`)
- `GET /health` -> `{"ok": true, "version": "0.3.0", "node": "localhost", "pid": int}`
- `GET /status` -> `{"node": "localhost", "version": "0.3.0", "pid": int, "queue_depth": int, "online_agents": [...], "agents": [...], "sessions": [...]}`
- `GET /sessions` -> `{"sessions": [...]}`
- `POST /register` / `POST /unregister` -> register or remove a cross-harness session
- `POST /wake` -> wake an idle registered session via native CLI resume
- `GET /wait?agent=<name>&timeout=<sec>&limit=<int>&ack=<0|1>` -> `{"messages": [...]}`
- `POST /send` `{sender, recipient, body, kind?, ref?, priority?, ttl_s?, dedup_key?, reply_to?, require_online?}` -> `{"id": str, "ids": [...], "delivered_to": [...], "status": "queued", "reason": ""}`
- `POST /pull` `{agent, limit?, priority?, lease_s?, ack?}` -> `{"messages": [...]}`
- `POST /ack` `{id, agent}` -> `{"id": str, "status": "read", "deleted": bool}`
- `GET /receipt/<id>` -> `{"id": str, "status": str, "reason": str, "sender": str, "reply_to": str, "reply_target": str, "ts": float}`
