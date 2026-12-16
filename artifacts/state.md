# state

Stamp: jchat@dev@5c10aa9 · 2026-12-16
Version: 0.3.2
posture: active

Overwritten each session. Where this file and git or a gate disagree, git and the gate win.

## Works (with evidence)

- `jchat 0.3.2` (`main` == tag `v0.3.2` == `5ed102e`; PyPI `0.3.2`, `CI and Publish` run `49848542865` success on 3.11-3.15 + publish): single-file stdlib localhost bus (`jchat.py`) with `stop`/`restart`, version-mismatch warning, `alive_sessions` + `--require-alive`, `join`/`register` `_harness_pid()` + `meta.pid_start` + Linux/macOS zombie-PID handling, MCP `priority`/`dedup_key`, `JCHAT_DISABLED=1` MCP guard, `pull --also`, and `docs/spec.md`.
- Hosts on `0.3.2` (2026-12-16): `vmac` (`~/.venvs/py315`, `jchat restart` -> `version=0.3.2`); `vlix` (`~/.venvs/py315`, `jchat restart` -> `pid=216101 version=0.3.2`, `11` sessions and queue kept, `DOCTOR: PASS`).
- Post-release review of `d3b8f71..13c53ba` (non-writer `reviewer`, 2026-12-16): `ACCEPT`; only `_pid_alive` changed at runtime. Its one major finding (Linux `/proc` Z branch untested) is fixed by `5c10aa9` (dev, test-only).
- 7-stack `artifacts/` control layer (`AGENTS.md`, `artifacts/*`): `0` open items, `0` todos.

## Broken or in flight

- None. Reviewer minors kept as known behaviour: a pid reaped between `os.kill` and the `/proc` read counts alive for one poll; on macOS each liveness check of a live pid spawns `ps` (2 s timeout).

## Last gate results

- `pytest -q tests/test_jchat.py`: `52 passed in 20.28s` (`5c10aa9`); the new test fails on a mutant with the Z check disabled (`1 failed, 3 passed`, reproduced by the reviewer). One reviewer run had `test_stop_restart_preserves_queue_and_warns_version_mismatch` fail once (`1 failed, 51 passed`), passing on rerun: pre-existing flake, cause UNKNOWN (inferred timing/port).
- `python3 jchat.py doctor`: `DOCTOR: PASS (jchat 0.3.2)`.

## Environment

- Hosts: `vlix` (Linux, `pytest` in `~/.venvs/jarness-test`) and `vmac` (macOS), both `jarness@a891364`.

## Next action

- `5c10aa9` is test-only: it rides with the next release; `main` stays at `5ed102e` until then (owner).
