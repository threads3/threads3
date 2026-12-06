# x/code — agent notes

Read `../../AGENTS.md`, `../../deep/AGENTS.md` and `../../tools/coding/AGENTS.md` first.

- `x/code` is the embeddable foundation of the terminal coding agent, not the TUI. It composes public `deep`, `tools/coding`, `tools/web`, `policy`, `sandbox` and `log`; do not move durable execution, middleware or filesystem semantics here.
- Approval modes are user-facing names over `policy`: `plan` = read-only, `ask` = suggest, `auto` = auto-edit, `yolo` = full-auto. The same policy middleware must govern sub-agents through `deep.WithSubAgentMiddleware`.
- `bash` and fixed-argv git inspection are `exec` tools even when a git operation is conceptually read-only: repository configuration can invoke helper processes. Sandbox injection must copy the tool call rather than mutate it; `outside_sandbox` remains classification-gated.
- Project skills are exposed through per-skill `os.Root` filesystems rather than mutable host paths; after discovery, workspace symlink changes must not let skill reads escape the project or the individual skill directory.
- Project sessions live in `<configdir>/sessions/<project-key>` using `log.NewJSONL`; the sessions subtree must be real directories (no relocation symlinks) and must resolve outside the workspace. Tests always pass a temporary `ConfigDir` and use `integrations/model/fake`.
- `x/code/tui` is the Bubble Tea v2 terminal shell. Queueing is local UI state: `!` steers the active turn through `Agent.Steer`, other input is follow-up. Durable input is built only after `@file` expansion/media extraction in the UI, never inside a replayed durable step. Git recovery uses whole-worktree commits under `refs/threads3/checkpoints/`; do not use `git stash push` because it mutates the worktree and has different untracked-file semantics.
