# Component compatibility

The portable retrieval contracts live in `x/rag`. Adapter modules are versioned independently; the rows below are the combinations continuously exercised by CI. "Contract" means the shared `retrievertest` suite: recall, filters, TopK, delete visibility, replacement, and concurrent writes.

| Component | Module | Backend version in CI | Contract coverage | Notes |
|---|---|---:|---|---|
| pgvector indexer/retriever | `x/rag/indexer/pgvector` | pgvector 0.8.0 / PostgreSQL 17 | Docker integration + contract | Cosine distance; HNSW index up to pgvector's 2,000-dimension limit; exact metadata JSON containment filters; vector queries only |
| Qdrant indexer/retriever | `x/rag/indexer/qdrant` | Qdrant 1.13.0 | Docker integration + contract | REST API; cosine vectors; arbitrary document IDs mapped to deterministic point IDs; vector queries only |
| Milvus indexer/retriever | `x/rag/indexer/milvus` | Milvus 2.6.25 | Docker Compose integration + contract | RESTful v2 quick setup, varchar IDs, strong consistency searches; vector queries only |
| OpenAI-compatible embedder | `integrations/embedding/openai` | API-compatible servers | Offline contract with a scripted server | Implements `x/rag.Embedder`; configure `Dimensions` when a pipeline needs `Dim()` before the first call |
| kv-backed default retrieval | `rag` | any `kv.Store` | Existing package tests + loader contract | `ComponentLoader`, `SplitTransformer`, `IndexRetriever` adapt the existing loaders, splitter and hybrid retrieval |

Vector database adapters require callers to embed text first. They reject text-only and hybrid queries; use a reranker or the kv-backed retriever for lexical/hybrid retrieval.
