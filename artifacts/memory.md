# memory

Verified lessons the code and git do not show. This project only. No state, secrets, or unverified claims.

- trigger: `jchat listagents` drops hook-registered sessions immediately after a hook fires
  cause: Harnesses invoke hooks through `sh -c`, so `os.getppid()` records the short-lived shell PID rather than the harness process PID.
  repair: Walk ancestors via `_harness_pid()` to the nearest non-shell process and store `meta.pid_start` for PID-reuse protection.
  evidence: `jchat.py` `_harness_pid()` and `tests/test_jchat.py::test_hook_via_shell_registers_harness_pid_not_shell`
  scope: `jchat.py` (`hook`, `wait`, `mcp`, `join`)

- trigger: Plain `PreToolUse` hook stdout never reaches the model
  cause: Claude Code discards plain stdout from `PreToolUse` hooks; pulling with `--ack` there deletes messages unseen.
  repair: In `jchat hook --format text`, exit 0 without pulling when `hook_event_name == "PreToolUse"`; deliver on `SessionStart` and `UserPromptSubmit` (`PreInvocation` for Antigravity `--format agy`).
  evidence: `jchat.py` `LEGACY_HOOK_EVENTS` and `main()` `hook` branch
  scope: `jchat.py` (`install-hooks`, `hook`)

- trigger: `pip install -U jchat` upgrades the CLI binary while an older daemon PID remains listening on `127.0.0.1:8765`
  cause: Long-lived `jchat serve` keeps running across wheel upgrades unless signaled.
  repair: Emit a version-mismatch warning in `ensure_running()` and run `jchat restart` (graceful `SIGTERM`, preserving SQLite queue and receipts).
  evidence: `jchat.py` `stop_daemon()` and `ensure_running()`
  scope: `jchat.py` (`0.3.2+`)
