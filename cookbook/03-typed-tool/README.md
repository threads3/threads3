# 03-typed-tool — 类型化工具

`tool.Typed` 把一个 Go 函数变成工具：入参 struct 自动派生 JSON Schema（`desc`/`enum` tag、omitempty/指针 → 可选、嵌套 struct），调用时严格解码，非法入参返回 `invalid arguments`。

运行：`go run ./cookbook/03-typed-tool`（`-live` 用真实供应商）。
