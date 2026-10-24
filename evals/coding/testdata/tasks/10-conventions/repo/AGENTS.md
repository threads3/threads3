# Project conventions

- Errors: every package declares its sentinel errors in `errors.go`. Errors returned
  from a package must wrap one of its sentinels with `%w` and their message must
  start with the package name and a colon, e.g. `config: missing key "port"`.
- Logging: library packages (everything except `cmd/`) must never call `fmt.Print*`,
  `log.*` or write to stdout/stderr directly; use `internal/logx`.
- Tests: every new exported function gets a table-driven test.
- Run `go vet ./...` and `go test ./...` before finishing.
