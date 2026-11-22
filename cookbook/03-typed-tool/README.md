# 03-typed-tool — typed tools

`tool.Typed` turns a Go function into a tool: the JSON Schema is derived from the input struct (`desc`/`enum` tags, omitempty/pointers → optional, nested structs), calls are decoded strictly, and invalid arguments come back to the model as `invalid arguments`.

Run: `go run ./cookbook/03-typed-tool` (`-live` uses a real provider).
