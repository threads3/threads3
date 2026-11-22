## Summary

Explain *why* this change is needed in a few sentences.

## Checklist

- [ ] `gofmt -l .` prints nothing
- [ ] `go vet ./...`, `staticcheck ./...`, and `golangci-lint run ./...` pass
- [ ] `go test -race -count=1 ./...` passes offline (no API keys or network required)
- [ ] Durability / security invariants preserved (if touching execution, storage, sandbox, or middleware)
- [ ] Docs / GoDoc `Example*` tests updated (if changing public APIs); `api/*.txt` updated and breaking changes noted in `CHANGELOG.md` / `docs/migration.md`
- [ ] No new unpinned dependencies (any new dependency must be pinned to a version published ≥ 7 days ago)
