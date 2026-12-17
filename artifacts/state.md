# state

Stamp: jchat@dev@4338255 · 2026-12-17
Version: 0.3.2 (dev carries unreleased steer-first delivery; no version bump yet)
posture: active

Overwritten each session. Where this file and git or a gate disagree, git and the gate win.

## Works (with evidence)

- `jchat 0.3.2` released (`main` == tag `v0.3.2` == `5ed102e`; PyPI `0.3.2`).
- Steer-first delivery on `dev` (`db24378`, `e8455db`, `4338255`): sends default to `delivery: steer` (CLI `send`/`reply`, MCP `send_message`), `--queue` / `delivery: "queue"` keeps turn-boundary delivery; every send is queued first, so the queue is the fallback. In-turn pickup at Claude `PostToolUse` (additionalContext) and `Stop` (block/reason, skipped on `stop_hook_active`), agy `PreInvocation` with `invocationNum > 0`, and blocked waiters. Receipts stay `queued` until consumed; steer pickups read as `steered:hook:<Event>`. Send response carries per-target route forecasts. Old DB rows migrate as `queue`. Per-harness capability table in `docs/spec.md`.
- Review: non-writer `reviewer`, 2026-12-17: `ACCEPT` on `6c8d826..e8455db` (5 own mutants all caught), then `ACCEPT` on the nit fixes `e8455db..4338255`.
- Real Claude Code e2e (isolated bus, `claude -p --model haiku`): tool execution -> `steered:hook:PostToolUse`, queue message untouched, token once in transcript; active reasoning -> `steered:hook:Stop`; SIGKILL mid-tool -> both messages still queued, no read receipt; idle -> queued, read after `--resume`. agy steering is unit-tested only.
- 7-stack `artifacts/` control layer: `0` open items, `0` todos.

## Broken or in flight

- None. Known behaviour (reviewer minors): `meta.steer` is sticky per session, so a route can forecast `hook` after hooks were removed (message still queued, no loss); top-level send `delivery` echoes the request even on a dedup hit (per-target routes are accurate); each Claude tool call now runs one `jchat hook` process (~0.18 s).

## Last gate results

- `pytest -q tests/test_jchat.py`: `61 passed in 14.81s` (`4338255`); reviewer reproduced `61 passed`.
- `python3 jchat.py doctor`: `DOCTOR: PASS (jchat 0.3.2)`.

## Environment

- Hosts: `vlix` (Linux, `pytest` in `~/.venvs/jarness-test`) and `vmac` (macOS).

## Next action

- Release of steer-first delivery (version bump, `main`, tag, PyPI) is Hamm's call. Installed hosts need `jchat install-hooks claude` / `agy` rerun after upgrade to get the `--steer` hooks.
- Follow-ups not wired: Cursor/Copilot hook steering, opencode HTTP `delivery: steer`, Claude MCP channels for idle wake.
