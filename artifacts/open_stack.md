# open stack

Everything open, most urgent first: problems and decisions waiting on the owner. A problem makes a recorded fact, gate, figure or result wrong, or blocks the top goal; anything less is a todo item. Severity is `blocker` (the top goal cannot advance) or `major` (a recorded claim is untrue). Each row has its fix at the top of `todo_stack.md`. Delete a row when it is resolved; the evidence goes in the commit message.

## 0.4.0

| ID | Severity | Symptom | Evidence | Fix item |
|---|---|---|---|---|
| P-1 | decision | `jchat install-hooks opencode` writes a `hooks` key that opencode ignores, so it installs nothing that runs. Options: (1, recommended) remove the opencode hook target and point opencode users to MCP `check_inbox`; (2) keep and document as inert; (3) ship an opencode plugin that calls `jchat hook` (new harness-specific code). Removing a CLI target changes public API, so the choice is Hamm's. | opencode 2.4.4 `debug config` drops the key; a live opencode run fired no hooks (2026-12-17, `docs/spec.md`) | none until decided |
