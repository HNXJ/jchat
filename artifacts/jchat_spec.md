# jchat v0.2 Specification

Installable Python >=3.15 stdlib-only package (`pip install jchat`) providing a decentralized node graph for agent signaling, notifications, and live status monitoring via Python API, CLI, and MCP stdio.

## Core Principles
1. **Signal & pointer center, not chat history:** `body` is strictly `<= 1000` characters (`400 payload_too_large` if exceeded). Pointers (`ref`) carry `git:`, `gh:`, `drive:`, `file:`, or `https:` addresses.
2. **Delete-on-read ephemerality:** Once an agent pulls and acknowledges `read` (`POST /ack`), the message row is hard-deleted (`DELETE FROM messages WHERE id = ?`). Only a 1 h in-memory body-less receipt (`id -> {status, reason, ts}`) is kept.
3. **Two-phase crash-safe delivery:** `POST /pull` leases unleased messages (`lease_until = now + lease_s`, default `30 s`) and sets receipt to `delivered`. `POST /ack` hard-deletes them and sets receipt to `read`. Crashed pulls return to the queue when the lease expires.
4. **Online vs. offline = live handshake:** `POST /ping` probes an agent's live loopback callback (`/ping` with nonce) or process PID.
5. **Decentralized node graph & netmodes (`JCHAT_NETMODE`):**
   - `localhost` (default): binds `127.0.0.1` only; outbound remote peers refused (`node_out_of_mesh`).
   - `allowlist`: requires `JCHAT_KEY` + `JCHAT_ALLOW_IPS`; inbound and DNS-resolved outbound IPs must belong to loopback or `JCHAT_ALLOW_IPS`.
   - `tailscale`: requires `JCHAT_KEY`; inbound and DNS-resolved outbound IPs must belong solely to loopback, `100.64.0.0/10`, or `fd7a:115c:a1e0::/48`.
   - `cloud`: requires `JCHAT_KEY` + `https://` `JCHAT_CLOUD_URL` relay.
   - Wildcard binds (`0.0.0.0`, `::`, `*`) are always refused. Non-localhost modes authenticate with HMAC-SHA256 (`X-JChat-Ts`, `X-JChat-Nonce`, `X-JChat-Sig`) with 30 s skew limit and nonce replay cache.

## Added Features
1. `dedup_key` idempotency + bounded transient retry (`2` retries) on peer push.
2. Two-phase lease (`lease_s=30`) + hard `DELETE` on `ack`.
3. Body-less `failed` receipts on `ttl_expired`, `agent_offline`, `node_unreachable`, `node_out_of_mesh`.
4. HMAC-SHA256 + timestamp/nonce signing for peer/allowlist traffic.
5. `jchat install-hooks` (`claude|agy|opencode|cursor`, `--remove`) with backups.
6. Priority (`normal` | `urgent`; `urgent` delivered first).
7. `jchat status` (node + agent online/offline, queue depth, zero bodies) + `jchat doctor` (loopback self-test).

## HTTP Endpoints (JSON)
- `GET /health` -> `{"ok": true, "version": "0.2.0", "node": str, "netmode": str}`
- `POST /register` `{agent, callback_url?, pid?, task?, ref?, unregister?}` -> `{"ok": true, "agent": str, "online": bool}`
- `POST /ping` `{agent}` -> `{"agent": str, "online": bool, "rtt_ms": float|null}`
- `POST /send` `{sender, recipient, kind, body, ref?, priority?, ttl_s?, dedup_key?, reply_to?, require_online?}` -> `{"id": str, "status": "queued"|"delivered"|"failed", "reason": str, "recipients"?: [...]}`
- `POST /ingest` (peer push, `hop_ttl >= 1`) -> `{"id": str, "status": "queued"}`
- `POST /pull` `{agent, limit?, priority?, lease_s?}` -> `{"messages": [...]}`
- `POST /ack` `{id, agent, status?}` -> `{"id": str, "status": "read", "deleted": bool}`
- `GET /receipt/<id>` -> `{"id": str, "status": str, "reason": str, "ts": float}`
- `GET /status` -> `{"node": str, "netmode": str, "queue_depth": int, "agents": [...]}`
