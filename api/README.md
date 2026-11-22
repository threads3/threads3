# Exported API snapshots

One file per public package (`deep.txt` = package `deep`, `kernel_checkpoint.txt` = `kernel/checkpoint`): every exported name, one per line, signatures without parameter names. `go test ./internal/apicheck` fails when the source differs, so every API change shows up in review:

```sh
THREADS3_UPDATE_API=1 go test ./internal/apicheck   # accept the change
```

A removed or changed line breaks callers: note it under Changed / Removed in `CHANGELOG.md` and in `docs/migration.md`. Added lines are new API — keep them small and documented.
