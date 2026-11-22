# 28-graph-map — map nodes

A graph `map` node runs a subgraph for every element of an array concurrently (bounded concurrency, results in order): function nodes + map + collecting state.

Run: `go run ./cookbook/28-graph-map` (`-live` uses a real provider).
