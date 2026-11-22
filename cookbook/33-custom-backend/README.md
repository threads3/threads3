# 33-custom-backend — your own file backend

A deep agent's file tools keep files in a `backend.Backend` (`Read`, `Write`, `Delete`, `List` over virtual absolute paths). This one keeps every revision of every file in memory — the shape of a versioned object store or a database table. `deep.WithBackend(store)` plugs it in, `deep.CompositeBackend` can mount it under a prefix next to other backends, and the test runs `backendtest.Run`, the contract suite every backend must pass (concurrent writes, binary content, listings, deletes; `Executor` and `Grepper` when implemented).

Run: `go run ./cookbook/33-custom-backend` (`-live` uses a real provider).
