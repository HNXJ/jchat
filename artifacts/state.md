# state

Stamp: jchat@dev@0debbcd · 2026-12-21
Version: 0.4.1 released (`main` == tag `v0.4.1` == `0debbcd`, PyPI 0.4.1)
posture: active

Overwritten each session. Where this file and git or a gate disagree, git and the gate win.

## Works (with evidence)

- `jchat 0.4.1` released 2026-12-21 on Hamm's word: `main` == tag `v0.4.1` == `0debbcd`; release run 50908074995 (tests and publish) success; PyPI serves the 0.4.1 wheel and sdist. Changes: `install-hooks <harness>` without `--agent` names sessions after the harness; `install-hooks opencode` refuses (`P-1`). Independent review ACCEPT with nits; `94 passed` on py3.15; doctor PASS. vlix: `pip install -U`, `jchat restart` (pid 2949973, 0.4.1), doctor PASS, refusal checked live (exit 1, nothing written), skill copied to both profiles.

- `jchat 0.4.0` released 2026-12-21 on Hamm's word: `main` == tag `v0.4.0` == `9d05a94`; GitHub release; PyPI wheel and sdist published by CI run 50876009995 (tests 3.11 to 3.15 and publish success). vlix synced: `pip install -U`, `jchat restart` (daemon pid 2812945, 0.4.0), hooks reinstalled for Claude (work and alt profiles) and agy (gains `Stop`), `jchat doctor` PASS; a board message reached this session through the new PostToolUse hook.
- 0.4.0 delivery: one delivery contract for every harness (`docs/spec.md`, Delivery Contract). Hook events map to `turn` / `mid` / `end` phases (`HOOK_FORMATS`); `jchat hook --format text|agy|cursor|copilot` (`--event` for Copilot). `end` continues a turn once and never after a continuation or an abnormal finish. Waiters lease and mark `read` only after the reply is written to an open peer (checked again just before the write). One hook run takes at most 5 messages (`HOOK_MAX_MESSAGES`), so the output stays under the 10,000-character context limit of Cursor, which drops anything longer, and of Claude Code. Hook runs always state the steer flag. Dedup hits report the stored mode per target (`delivery`, `dedup: true`). Claude-format hooks run by Cursor (`cursor_version`) or Copilot (`COPILOT_HOOK_DEPTH`) are ignored. A daemon reply cut off mid-body (stop/restart polling) raises `UnreachableError`, not a raw `http.client` error.
- Fleet awareness (2026-12-21, `docs/spec.md` Design Rules 8 to 10): session cards (`name` with owner rename recorded in `title_by`, self-only `doing` with timestamp, repo and branch from git); `jchat card`, `POST /card`, MCP `card`; compact roster lines in `listagents` and MCP `list_agents` (525 vs 5,795 chars for 11 live sessions); `@all` / `@repo:<owner/repo>` fan-out, queued by default, through per-recipient delivery with matched and evicted counts shown; SessionStart roster capped at 1,800 chars. Cards are declared identity, not authenticated authority (rule 11: loopback has no credential; enforcing ownership needs new transport, left out). `jchat.py` grew about 8.8%. The jarness board stopped START/END broadcasts (98.3% of 926 receipts in 23.9 h) and sends only kill notices; that change sits on jarness `_temp_board-targeted`.
- Live e2e on real harness CLIs (isolated bus, project-level hooks, `JCHAT_DISABLED=1` for user-level hooks), 2026-12-17: matrix in `docs/spec.md`. Claude Code, agy 1.6.0 and Copilot CLI 1.0.128 deliver in tool-running and active turns, keep messages queued when killed, and deliver after an idle resume; Cursor CLI print mode delivers at `postToolUse` only (no `stop` / `beforeSubmitPrompt` events). `jchat wait`: read in about 0.04 s; a killed waiter leaves messages queued.
- opencode 2.4.4: `/api/session/{id}/synthetic` accepts idempotent steer items without starting the agent (scratch session, via `opencode api`, no credential read); not wired (no session mapping, no model to verify, acceptance is not a read). opencode loads a config with a `hooks` key and drops it (`opencode debug config`), so since 0.4.1 `install-hooks opencode` refuses and points to `install-mcp opencode`; `--remove` cleans older entries (Hamm 2026-12-21, closing `P-1`; a local branch `_temp_opencode-hooks` at `55367e2` from 2026-12-18 took the same approach on pre-0.4.0 code and was left untouched).
- Claude Code channels: documented, not wired (per-launch opt-in, ignored under `-p`, org policy gate, no delivery acknowledgement).
- Hook overhead: median 0.14 to 0.32 s per hook process under host load about 15 (most of it imports); in `docs/spec.md`.
- 7-stack `artifacts/` control layer: `0` open decisions, `0` todos.

## Broken or in flight

- 0.4.0 qualification (2026-12-21), closure review ACCEPT with nits (fixed: `fanout_unsupported` claims narrowed to `@all`, since a 0.3.x daemon rejects `@repo:`; changelog notes the compact `listagents` default and mixed-version behavior): git cache bounded (`GIT_CACHE_MAX=256`, expired then oldest pruned; branch change visible after `GIT_CACHE_S`); CLI/MCP fan-out to a pre-0.4.0 daemon fails with `fanout_unsupported` instead of silently queueing to a literal `all` (found by the mixed-version check on a copy of the live DB: 215 sessions, 116 messages, 743 receipts migrated; 0.3.2 CLI against the 0.4.0 daemon OK); `CHANGELOG.md` and the README upgrade steps added. Interactive Cursor stays unverified live.

## Last gate results

- `pytest -q tests/`: `92 passed` on py3.15 at `50dc28d` (2026-12-21); `jchat.py doctor`: `DOCTOR: PASS (jchat 0.4.0)`; hosted CI run 50864992670 success on 3.11 to 3.15; wheel `jchat-0.4.0-py3-none-any.whl` (sha256 `9b19eb64…`) installs in a clean venv, doctor PASS.
- Fleet mutation check (21 mutants on cards, fan-out, roster, git cache, `fanout_unsupported`): 18 killed first; the 3 survivors (quiet untracked sessions excluded from fan-out, roster cap, `evicted=` in the send line) were test gaps, now covered: 21 of 21 killed.
- `pytest -q tests/test_jchat.py`: `77 passed` on py3.15 (`2026-12-18` after >64KiB hook payload, bus shutdown order, hook config `ValidationError`/`0o600`, and Copilot partial-remove fixes); prior `73 passed` on py3.15 and py3.14 (`jarness-test`).
- Mutation check (17 mutants on the contract code, full test file each): 17 killed, including the pre-write peer check, the Cursor abnormal-finish guard, the hook cap and the `HTTPException` mapping.
- `jchat doctor`: `DOCTOR: PASS (jchat 0.4.0)`, from source and from a freshly built `jchat-0.4.0-py3-none-any.whl` in a scratch venv.

## Environment

- Hosts: `vlix` (Linux, `pytest` in `~/.venvs/jarness-test`) and `vmac` (macOS).

## Next action

- Host sync (authorized by Hamm 2026-12-21) for vmac, vwin-pc, vwin-bastoslab, vmac-office: not reachable from vlix (no SSH route); do it at each host's next check-in: `pip install -U jchat`, `jchat restart`, `jchat install-hooks <harness> --agent <harness>` per installed harness, `jchat doctor`.
- Post-deployment evaluation: after a representative period, measure from receipts and logs only: board receipt volume (baseline at 0.4.0 install, 24 h: board 921 of 937 receipts; all 301 `cap_3` evictions and 140 of 145 `ttl_expired` failures are board; peer traffic 16 receipts, 5 failed; `listagents` 24 lines, 988 chars; 0 cards with `doing`; query in jarness `artifacts/ref/handout_2026-12-21.md`), `list_agents` size, `failed`/`evicted` receipts, stale cards, coordination failures. The board START/END removal deploys with the jarness board change (on jarness `dev@3c532ae` since 2026-12-21, gate RELEASE OK; jarness installs only from `main`, so it reaches hosts when Hamm approves that jarness `main` push).
