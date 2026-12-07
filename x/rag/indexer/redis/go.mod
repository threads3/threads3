module github.com/threads3/threads3/x/rag/indexer/redis

go 1.26.0

require (
	github.com/redis/go-redis/v9 v9.7.3
	github.com/threads3/threads3 v0.4.0
)

require (
	github.com/cespare/xxhash/v2 v2.2.0 // indirect
	github.com/dgryski/go-rendezvous v0.0.0-20200823014737-9f7001d12a5f // indirect
	github.com/santhosh-tekuri/jsonschema/v6 v6.0.2 // indirect
	golang.org/x/text v0.41.0 // indirect
)

replace github.com/threads3/threads3 => ../../../..
