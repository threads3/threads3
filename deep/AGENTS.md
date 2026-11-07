# deep — agent notes

Deep Agents `create_deep_agent` on agentkit. Read `../kernel/AGENTS.md` and `../agentkit/AGENTS.md` first; design 23 (R3) rewrites this package.

- `New(model, opts…)` / `Open("provider:model", opts…)` (`integrations/model/provider.Open`). Default threads: SQLite `<stateDir>/deep.db` (`.threads3`); `InMemory()`, `WithCheckpointer`. Close releases the store.
- Stack: `todo_list` (todo_write + `Todos`), `filesystem` (coding file tools over a `Backend`; WrapToolCall pins relative/missing paths under `/`), `subagents` (`task` {description, subagent_type}; default `general-purpose`; child thread `<thread>/task/<call>` is continued, never restarted; child pauses surface as one nested interrupt, stale replayed answers skipped), `summarization` (before_model fold to `[RemoveAll, summary, tail]`, tail starts at a plain user turn), user middleware (same name = replace in place), `skills`, `memory` (AGENTS.md files per call), `human_in_the_loop` (`WithInterruptOn`, also on sub-agents).
- Backends: `StateBackend` (`Files` channel, keys "/path", per thread), `FilesystemBackend(dir)` (`os.Root`: no escape via `..` or symlinks, `TestFilesystemBackendStaysInRoot`), `SharedBackend` (process memory), `CompositeBackend(def, routes)` (longest prefix first). bash is not offered (no sandboxed shell backend yet).

