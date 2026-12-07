# x/rag — agent notes

Read `../AGENTS.md` first.

- `x/rag/` — portable retrieval component contracts: streaming `Loader`/`Transformer`, `Embedder`, `Indexer`, `Retriever`, `Reranker`; `MemoryIndexer` is the in-memory vector-native reference implementation; `Pipeline` is durable incremental indexing on `kv` content-hash state; `SearchTool` exposes any retriever to agents. Contract suites live in `x/rag/loadertest`, `x/rag/embeddertest`, and `x/rag/retrievertest` (recall, filters, TopK, deletion visibility, concurrent writes). Vector database adapters are independent modules under `x/rag/indexer/{pgvector,qdrant,milvus,chroma,elasticsearch,redis,weaviate}; provider adapters similarly live under x/rag/embedder, x/rag/reranker, and x/rag/loader`; never move their drivers or service-specific dependencies into the main module.
- `rag/` remains the kv-backed default retrieval stack. `rag.ComponentLoader`, `rag.SplitTransformer`, and `rag.IndexRetriever` adapt it to these interfaces.
