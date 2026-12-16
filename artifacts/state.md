# state

Stamp: jchat@dev@41b73b3 · 2026-12-16
Version: 0.3.2
posture: active

Overwritten each session. Where this file and git or a gate disagree, git and the gate win.

## Works (with evidence)

- `jchat 0.3.2` (`41b73b3`): single-file stdlib localhost bus (`jchat.py`) with `stop`/`restart`, version-mismatch warning, `alive_sessions` + `--require-alive`, `join`/`register` `_harness_pid()` + `meta.pid_start`, MCP `priority`/`dedup_key`, `JCHAT_DISABLED=1` MCP registration guard, `pull --also`, and `docs/spec.md`.
- 7-stack `artifacts/` control layer (`AGENTS.md`, `CLAUDE.md`, `artifacts/*`): `0` open items, `0` todos.

## Broken or in flight

- None.

## Last gate results

- `pytest -q tests/`: `48 passed in 11.83s` (`41b73b3`).
- `python3 jchat.py doctor`: `DOCTOR: PASS (jchat 0.3.2)`.
- Package install smoke (`pip install --no-deps` in fresh venv): `jchat --version` == `jchat 0.3.2`, `jchat doctor` PASS.

## Environment

- Host: `vlix` (Linux, Python 3.11+ / `pytest` in `~/.venvs/jarness-test`).

## Next action

- Owner: fast-forward `main` <- `dev`, publish GitHub release `v0.3.2` (triggers PyPI publish), then run `~/.venvs/py315/bin/pip install -U "jchat==0.3.2" && jchat restart`.
