# fact stack

Durable facts the human authorized. Agents propose and never edit. No state, no pending work.

## Standalone single-file localhost bus

`HNXJ/jchat` is an independent public PyPI package (`jchat`) implemented in a single stdlib-only Python module (`jchat.py`, Python >= 3.11) backed by SQLite WAL on `127.0.0.1:8765`. Scope: `jchat.py`, `pyproject.toml`, `docs/spec.md`. Authorized: Hamm, 2026-11-28.

## Ephemeral ring buffer and untrusted-data framing

`jchat` keeps at most the latest 3 queued messages per `(sender, recipient)` direction (`evicted` / `cap_3` on overflow), hard-deletes read rows on `ack`, persists `receipts` across daemon restarts (24 h TTL), and wraps delivered payloads in `[JCHAT UNTRUSTED DATA ...]`; durable work lives in git/GitHub via `--ref`. Scope: `jchat.py`, `skills/jchat/SKILL.md`. Authorized: Hamm, 2026-11-28.

## Hosted CI eligibility

`HNXJ/jchat` is a public PyPI package and runs hosted GitHub Actions (`.github/workflows/workflow.yml`, Python 3.11–3.15 test matrix and PyPI publish on GitHub release). Scope: `.github/workflows/workflow.yml`. Authorized: Hamm, 2026-12-16.
