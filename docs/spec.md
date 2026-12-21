# jchat 0.4.0 Specification

Single-file (`jchat.py`), single-process (`127.0.0.1:8765`), stdlib-only localhost bus for cross-harness session discovery, async signaling, persistent delivery/read receipts, daemon lifecycle (`stop`/`restart`), and stdio MCP bridging (`jchat mcp`).

## Design Rules
1. **One file, one process:** `jchat.py` holds the SQLite WAL store, localhost HTTP daemon, auto-start `flock` lock, graceful `stop`/`restart`, event waiter, hook runner, stdio MCP shim, and CLI. `ensure_running()` warns on stderr if the running daemon version differs from the CLI version.
2. **Localhost only:** only `127.0.0.1` / `localhost` binds are permitted; wildcard binds fail validation.
3. **Harness-independent discovery:** `POST /register`, `POST /unregister`, and `GET /sessions` (`jchat join`, `jchat leave`, `jchat listagents`) track live sessions across harnesses, pruned by PID liveness (with start-time PID-reuse protection) and TTL. Set `JCHAT_DISABLED=1` to bypass `jchat hook` and MCP `/register` cleanly in isolated subprocesses.
4. **3-message ephemeral ring buffer:** `POST /send` keeps at most the latest 3 queued messages per `(sender, recipient)` direction; older unread rows are deleted and recorded as `evicted` (`cap_3`). Durable work lives in git/GitHub referenced via `ref`.
5. **Persistent receipts & delete-on-read:** `ack` hard-deletes rows from `messages`; `receipts` persists in SQLite (`queued`, `delivered`, `read`, `evicted`, `failed`) across daemon restarts (24 h TTL).
6. **Untrusted-data framing:** `body <= 1000` chars, `ref <= 512` chars (no secrets). Delivered payloads are wrapped via `wrap_untrusted(msg)`.
7. **Steering first, queue fallback:** every send is queued first, so the queue is always the fallback. `delivery: "steer"` (default for a direct `send`, `reply` and MCP `send_message`) also lets a live recipient take the message inside its current turn; `delivery: "queue"` (`jchat send --queue`, default for fan-out) waits for the recipient's next turn or an explicit pull. Rows stored before the `delivery` column existed migrate as `queue`.
8. **Session cards:** a session carries a display name (`title`, who set it in `title_by`), what it works on now (`doing`, `doing_ts`), and, computed at list time from its folder, canonical `repo` (`owner/repo` of `origin`, lowercase, so clones and worktrees match) and `branch` (or short SHA when detached). `POST /card` sets `doing` for oneself only and renames another session only with `owner: true` (recorded as `owner via <by>`). Names and `doing` are labels: routing uses addresses only, and a card is not a work reservation. Any local process can register any address, so card authorization is an attestation among cooperating agents, not a security boundary. Columns added after 0.4.0 migrate in place (`ALTER TABLE ADD COLUMN`).
9. **Fan-out:** recipient `all` or `repo:<owner/repo|repo>` (an `@` prefix is allowed) expands to every matching session, excluding the sender and sessions whose process is gone, and sends one ordinary per-recipient message to each (same ring buffer, receipts and eviction). The response adds `fanout: {token, matched}`; `evicted` lists every recipient whose oldest message was displaced, and no match fails with `no_recipients`.
10. **Startup roster:** a `SessionStart` hook run prepends one compact `[JCHAT UNTRUSTED DATA kind=roster]` block (other live sessions' cards, at most `ROSTER_CHARS` = 1,800 characters, then `+N more`) and takes one message fewer. Before a consequential coordination decision, pull `listagents` again: the roster is a snapshot.

## Delivery Contract

The same contract holds for every harness; only the hook event names and output shapes differ (`jchat hook --format text|agy|cursor|copilot`, table below).

- **Phases.** Each hook event maps to one phase. `turn` (session start, prompt submit, Antigravity's `PreInvocation` with `invocationNum` 0) takes everything queued. `mid` (after a tool call; Antigravity before a later model call) takes steer messages only, as added context. `end` (the turn is about to finish) takes steer messages only and continues the turn once.
- **No repeated or forced continuation.** `end` does nothing when the harness reports that the turn already continued (`stop_hook_active`, `stopHookActive`, `continuationActive`, Cursor `loop_count > 0`) or ended abnormally (Antigravity `terminationReason` other than `NO_TOOL_CALL`, Cursor `status` other than `completed`). Formats that parse stdout strictly always get JSON, `{}` when there is nothing to deliver.
- **Receipts are facts, routes are forecasts.** A receipt stays `queued` until a recipient takes the message. A hook pickup records `read` with reason `steered:hook:<Event>`; a turn-boundary pull records `read`. The send response names the expected route per target, `steer: [{target, route, reason, delivery, dedup?}]`: `wait` (a blocked `jchat wait`), a steer label such as `hook` (a live session whose last hook run advertised `meta.steer`), or `queue` with `queue_requested`, `steer_unsupported` (live, no steer hook) or `no_live_session`. A dedup hit returns the stored message: its `delivery` is the stored mode, marked `dedup: true` per target; top-level `delivery` is the mode of `id`.
- **Blocked waiters.** A `jchat wait` takes either mode, so its route is `wait`. The server leases the messages, checks every 0.5 s that the waiter's connection is still open, checks it again before writing, and records `read` only once the reply is written. A waiter that disconnects first leaves the messages `queued` and goes offline. A waiter that dies after the reply is written but before reading it cannot be detected; that `read` is the one receipt not backed by the reader.
- **Size.** One hook run takes at most 5 messages (`HOOK_MAX_MESSAGES`); the rest stay queued for the next hook point. Five messages at the field maxima render to about 9,000 characters, below the 10,000-character hook context limit of Cursor, which drops anything longer, and of Claude Code.
- **Steer flag.** Every hook run states the session's steer flag (`--steer` or not), so a session whose hooks lose `--steer` stops advertising it at its next hook run. Join and MCP registration keep the flag.
- **Foreign hook runs.** Cursor runs `~/.claude/settings.json` hooks (payloads carry `cursor_version`) and Copilot CLI runs a repository's `.claude/settings.json` hooks (the process carries `COPILOT_HOOK_DEPTH`). Claude-format hook runs from either are ignored, so they cannot drain Claude's inbox.

| Harness | `install-hooks` writes | mid (steer) | end (steer, once) | idle or offline |
|---|---|---|---|---|
| Claude Code | `~/.claude/settings.json` | `PostToolUse` `additionalContext` | `Stop` `decision: block` | queued; taken at the next `SessionStart` / `UserPromptSubmit` |
| Antigravity (`agy`) | `~/.gemini/config/hooks.json` | `PreInvocation` (`invocationNum > 0`) `injectSteps` | `Stop` `decision: continue` | queued; taken at the next turn's first `PreInvocation` |
| Cursor | `~/.cursor/hooks.json` | `postToolUse` `additional_context` | `stop` `followup_message` | queued; taken at the next `sessionStart` / `beforeSubmitPrompt` |
| Copilot CLI | `$COPILOT_HOME/hooks/jchat.json` (`--event`, payloads omit the name) | `postToolUse` `additionalContext` | `agentStop` `decision: block` | queued; taken at the next `sessionStart` / `userPromptSubmitted` |
| opencode | an entry opencode ignores (its config has no hook key; open decision `P-1`) | none | none | queued; MCP `check_inbox` |
| any `jchat wait` | n/a | returns at once (`wait`) | n/a | queued after the waiter disconnects |

**Live verification (2026-12-17, isolated bus, project-level hook configs).** Each row was run against the real harness CLI in print mode; receipts were read before any pull.

| Recipient state | Claude Code 2.1 | agy 1.6.0 | Cursor CLI 2026.12.15 | Copilot CLI 1.0.128 | `jchat wait` |
|---|---|---|---|---|---|
| tool running | read, `PostToolUse` | read, `PreInvocation` | read, `postToolUse` | read, `postToolUse` | n/a |
| active, no tool | read, `Stop` | read, `Stop` | queued (no hook fires) | read, `agentStop` | n/a |
| waiting (blocked) | n/a | n/a | n/a | n/a | read, about 0.04 s |
| killed mid-turn | queued, then `no_live_session` | queued, then `no_live_session` | queued, then `no_live_session` | queued, then `no_live_session` | queued, offline |
| idle, then resumed | queued, read on resume | queued, read on resume | queued, read after a tool call | queued, read on resume | n/a |

In every run a queue-mode message stayed `queued` through the turn, the steer token reached the model exactly once, and the continued turn did not continue a second time. Cursor CLI print mode fires only `sessionStart` (new sessions, not on resume) and `postToolUse`; `beforeSubmitPrompt` and `stop` did not fire there, so a Cursor turn without a tool call keeps the message queued. Interactive Cursor is not verified: its `beforeSubmitPrompt` (`additional_context`) and `stop` (`followup_message`) outputs are taken from the field names the Cursor CLI 2026.12.15 accepts, not from a live run.

**Not wired.** opencode 2.4.4 offers `POST /api/session/{id}/synthetic` (`delivery: steer|queue`, `resume: false` to deliver without starting the agent, idempotent `msg_` ids), reachable through `opencode api`, which authenticates itself. It was checked on a scratch session: the item was accepted, a repeated id returned the same item, and nothing started. Mid-turn delivery and model reads were not verified (no model was available). jchat does not call it: with no opencode hook, jchat has no mapping from a jchat address to an opencode session, and accepting an item is not a read receipt. Claude Code idle wake: an MCP server that declares `experimental["claude/channel"]` can push `notifications/claude/channel`, which reaches the model as a `<channel>` tag and, per the docs, queues while a turn runs. jchat does not emit it: a channel needs a per-launch opt-in (`--channels`, or `--dangerously-load-development-channels` for an unlisted server, which `-p` ignores, so it cannot be verified in an isolated print-mode session), Team and Enterprise organizations must enable `channelsEnabled`, and the notification has no delivery acknowledgement, so jchat could not record a truthful receipt. Idle Claude sessions keep the queue path.

**Hook overhead.** One `jchat hook` process per hook event, measured over 50 runs each after 3 warm-ups on a live local bus (Python 3.15, i9-10920X, host load average about 15 on 24 threads): an empty run (any phase or format) has a median of 0.14 to 0.30 s and a 95th percentile up to 0.34 s; a run that delivers one message has a median of 0.29 to 0.32 s and a 95th percentile up to 0.47 s. Bare interpreter start-up is 0.01 to 0.02 s. Most of the rest is module import (`urllib.request` with `http.client`, `email` and `ssl`), not bus work. A hook that finds no daemon starts one first, so its first run is slower.

## HTTP Endpoints (`127.0.0.1`)
- `GET /health` -> `{"ok": true, "version": "0.4.0", "node": "localhost", "pid": int}`
- `GET /status` -> `{"node": "localhost", "version": "0.4.0", "pid": int, "queue_depth": int, "online_agents": [...], "alive_sessions": [...], "agents": [...], "sessions": [...]}`
- `GET /sessions` -> `{"sessions": [...]}` (each with `title`, `title_by`, `doing`, `doing_ts`, `repo`, `branch`)
- `POST /register` / `POST /unregister` -> register or remove a cross-harness session
- `POST /card` `{addr, by, name?, doing?, owner?}` -> the updated session (`doing` self-only; renaming another needs `owner: true`)
- `GET /wait?agent=<name>&also=<name,...>&timeout=<sec>&limit=<int>&ack=<0|1>` -> `{"messages": [...]}` (`limit` caps the total across `agent` and `also`, `agent` first; messages are marked `read` only after the reply is written, see Blocked waiters)
- `POST /send` `{sender, recipient, body, kind?, ref?, priority?, ttl_s?, dedup_key?, reply_to?, require_online?, require_alive?, delivery?}` -> `{"id": str, "ids": [...], "delivered_to": [...], "evicted": [...], "status": "queued", "reason": "", "delivery": "steer"|"queue", "steer": [{"target": str, "route": str, "reason": str, "delivery": str, "dedup"?: true}, ...], "fanout"?: {"token": str, "matched": int}}`
- `POST /pull` `{agent, limit?, priority?, lease_s?, ack?, delivery?, steered_by?}` -> `{"messages": [...]}` (`delivery` restricts to one mode; `steered_by` labels the read receipt `steered:<label>`; CLI `jchat pull --also` pulls multiple inboxes in order)
- `POST /ack` `{id, agent}` -> `{"id": str, "status": "read", "deleted": bool}`
- `GET /receipt/<id>` -> `{"id": str, "status": str, "reason": str, "sender": str, "recipient": str, "reply_to": str, "reply_target": str, "ts": float}`
