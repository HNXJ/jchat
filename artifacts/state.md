# state

Stamp: jchat@main@594d7cc · 2026-12-21
Version: 0.5.0 released (`main` == tag `v0.5.0` == `594d7cc`, PyPI 0.5.0)
posture: active

Overwritten each session. Where this file and git or a gate disagree, git and the gate win. Older detail: `git show 06f1e9c:artifacts/state.md`.

## Works (with evidence)

- 0.5.0 released 2026-12-21 on Hamm's word, release run 50927502123 success (`CHANGELOG.md`): hook median 41 to 44 ms against 102 to 122 ms for 0.4.1 under the same load; messages acked only after the output is flushed (an undelivered hook output keeps its message); superseded sessions leave fan-out after 1 h and the registry after 24 h (copy of the live DB: `@all` 240 -> 17 recipients); receipts for expired and displaced messages say what happened; `note` for recipients nobody live reads. Mixed versions work both ways (0.4.1 client or daemon).
- 0.4.1 released 2026-12-21 on Hamm's word: release run 50908074995 success; `install-hooks <harness>` without `--agent` names sessions after the harness; `install-hooks opencode` refuses (`P-1`).
- 0.4.0 released 2026-12-21 (`9d05a94`): one delivery contract for every harness, session cards, `@all` / `@repo:` fan-out, startup roster (`docs/spec.md`).
- Live e2e on real harness CLIs (isolated bus), 2026-12-17: matrix in `docs/spec.md`. Interactive Cursor is not verified live.
- Not wired, with reasons in `docs/spec.md`: opencode `/synthetic`, Claude Code channels.
- Local branch `_temp_opencode-hooks` (`55367e2`) belongs to another session: left untouched.

## Last gate results

- `pytest -q tests/`: `116 passed` on py3.15 at `4688c6f`; 20 of the new or changed tests fail on 0.4.1; 3 mutants of the review fixes killed; `jchat.py doctor`: `DOCTOR: PASS (jchat 0.5.0)`.
- Independent review of 0.5.0 (2026-12-21): ACCEPT with nits, then ACCEPT on the fixes. Accepted trade-off: in an app with several live chats in one process, a chat quiet for 1 h misses `@all` until its next hook run.

## Environment

- Hosts: `vlix` (Linux, `pytest` in `~/.venvs/jarness-test`) runs 0.5.0 (daemon restarted, `DOCTOR: PASS`, both skill copies updated); `vmac` (macOS) ran 0.4.1 per jarness `4b9221a` and is not upgraded yet. 0.4.1 and 0.5.0 work together.

## Next action

- `vmac`: `pip install -U jchat`, `jchat restart`, `jchat doctor`, copy the skill to each profile; hooks need no change.
- Post-deployment evaluation, from receipts and logs only: baseline at the 0.4.0 install over 24 h was 921 board receipts of 937, all 301 `cap_3` evictions and 140 of 145 `ttl_expired` failures from the board, 16 peer receipts with 5 failed, and 0 cards with `doing` (query in jarness `artifacts/ref/handout_2026-12-21.md`). The board stopped START/END notices on `vlix` on 2026-12-21 16:02 (jarness `3c532ae`): measure from there.
