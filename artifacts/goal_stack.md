# goal stack

Top = current focus. One line per goal: "be able to <do X>", then the check that holds it. A goal with no check is a todo item.

- G-1 be able to run a single-file, stdlib-only localhost agent bus (`127.0.0.1:8765`) with graceful daemon lifecycle (`stop`, `restart`, version-mismatch warning). Held by: `jchat doctor` and `pytest -q tests/`.
- G-2 be able to discover live sessions across harnesses (`join`, `register`, `listagents`, `hook`, `mcp`, `wait`) with PID-reuse protection and clear `alive` vs. `waiting` state. Held by: `pytest -q tests/ -k "pid or session or require_alive"`.
- G-3 be able to exchange bounded (`<=1000` chars) async messages with a 3-message per-direction ring buffer, persistent SQLite receipts, untrusted-data framing, and CLI/MCP parity. Held by: `pytest -q tests/ -k "mcp or pull or ring or cap"`.
- G-4 be able to ship clean Python >=3.11 packaging, hosted CI, and 7-stack workspace hygiene (`artifacts_check.py --strict` == `VERDICT: ACCEPT`, 0 open items, 0 todos). Held by: `artifacts_check.py --strict .`.
