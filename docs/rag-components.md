# Retrieval components

`x/rag` defines small, composable retrieval interfaces:

- `Loader` streams `Document` values from a `Source`.
- `Transformer` splits, cleans or enriches a document stream.
- `Embedder` converts text batches to fixed-size vectors.
- `Indexer` upserts and deletes document/vector pairs.
- `Retriever` answers vector/filter/top-k queries.
- `Reranker` reorders initial hits.

The package includes `MemoryIndexer` (an in-memory reference indexer/retriever), contract suites (`loadertest`, `embeddertest`, `retrievertest`), and `SearchTool` for exposing any retriever as an agent tool.

## Durable incremental indexing

`x/rag.Pipeline` runs `Loader → Transformer* → Embedder → Indexer` inside `durable`. Each document mutation is a memoized durable step, so a crashed run can resume without repeating completed mutations. A `kv` store tracks document content hashes and unchanged documents are skipped. `Namespace` is required and must identify the destination index, because hash state is not safe to share across different indexes:

```go
pipe := rag.Pipeline{
    Loader:    myLoader,
    Embedder:  embedder,
    Indexer:   index,
    State:     kvStore,
    Namespace: []string{"rag", "my-index"},
}
stats, err := durable.Run(ctx, store, thread, func(c durable.Ctx) (rag.PipelineStats, error) {
    return pipe.Run(c, source)
})
```

Loader and transformer iteration must be deterministic across replay. Index adapters must make upsert and delete idempotent. Pipeline state carries a monotonically increasing generation so a replayed prune step does not delete chunks written by a newer completed run. Pruning first tombstones hash state, so a crash between index deletion and state cleanup cannot make a later unchanged document skip re-indexing. A pipeline namespace is still single-writer: do not run concurrent indexing workflows into the same destination namespace.

## Existing rag migration

The existing kv-backed `rag` package remains supported and now adapts to the component interfaces:

- `rag.ComponentLoader` loads `x/rag.Source` values with the registered file loaders.
- `rag.SplitTransformer` applies the recursive splitter as a transformer.
- `rag.IndexRetriever` exposes the kv-backed index as a retriever.

The kv-backed index owns embedding internally, so it supports text and hybrid retrieval but does not use caller-supplied vectors. Vector-database adapters are the inverse: they use supplied vectors and reject text-only queries.

## Vector databases

See [COMPATIBILITY.md](../COMPATIBILITY.md) for supported versions and CI coverage. Each database adapter is an independent Go module:

```sh
go get github.com/threads3/threads3/x/rag/indexer/pgvector@latest
go get github.com/threads3/threads3/x/rag/indexer/qdrant@latest
go get github.com/threads3/threads3/x/rag/indexer/milvus@latest
```

Additional independent adapters cover Chroma, Elasticsearch/OpenSearch, Redis vector sets, and Weaviate. Provider adapters cover Voyage/Cohere/Jina embeddings, Cohere/Jina/Voyage reranking, and loaders for readable webpages, CSV/XLSX, S3, GCS, Notion, Confluence, and GitHub. `x/rag.DirectoryLoader` covers local text/Markdown directories. `x/rag` also includes Markdown-heading, dependency-free code-boundary, embedder-based semantic, and MinHash-dedup transformers, plus `LLMReranker` for model-based relevance ordering. Tree-sitter parsing and local BGE ONNX models remain optional backend choices rather than required dependencies of the main module.
