# Component compatibility

The portable retrieval contracts live in `x/rag`. Adapter modules are versioned independently; the rows below are the combinations continuously exercised by CI. "Contract" means the shared `retrievertest` suite: recall, filters, TopK, delete visibility, replacement, and concurrent writes.

| Component | Module | Backend version in CI | Contract coverage | Notes |
|---|---|---:|---|---|
| pgvector indexer/retriever | `x/rag/indexer/pgvector` | pgvector 0.8.0 / PostgreSQL 17 | Docker integration + contract | Cosine distance; exact vector scans preserve collection/metadata filters; vector queries only |
| Qdrant indexer/retriever | `x/rag/indexer/qdrant` | Qdrant 1.13.0 | Docker integration + contract | REST API; cosine vectors; arbitrary document IDs mapped to deterministic point IDs; vector queries only |
| Milvus indexer/retriever | `x/rag/indexer/milvus` | Milvus 2.6.25 | Docker Compose integration + contract | RESTful v2 quick setup, varchar IDs, strong consistency searches; vector queries only |
| Chroma indexer/retriever | `x/rag/indexer/chroma` | Chroma 1.5.9 | Docker integration + contract | Chroma v2 REST API; cosine collection; vector queries only |
| Elasticsearch/OpenSearch indexer/retriever | `x/rag/indexer/elasticsearch` | Elasticsearch 8.18 / compatible OpenSearch | Docker integration + contract for Elasticsearch; OpenSearch compile/CI matrix boundary | dense_vector / knn_vector mappings; vector queries only |
| Redis indexer/retriever | `x/rag/indexer/redis` | Redis 8 vector sets | Docker integration + contract | `VADD`/`VSIM`; filtered vector queries use Redis attribute expressions; vector queries only |
| Weaviate indexer/retriever | `x/rag/indexer/weaviate` | Weaviate 1.41.0 | Docker integration + contract | REST objects + GraphQL nearVector; primitive metadata equality filters are pushed to GraphQL; vector queries only |
| OpenAI-compatible embedder | `integrations/embedding/openai` | API-compatible servers | Offline contract with a scripted server | Implements `x/rag.Embedder`; configure `Dimensions` when a pipeline needs `Dim()` before the first call |
| Voyage embedder | `x/rag/embedder/voyage` | Voyage HTTP v1 | Offline scripted-server tests | Indexed embedding response ordering and dimension validation |
| Cohere embedder | `x/rag/embedder/cohere` | Cohere HTTP v2 | Offline scripted-server tests | `input_type=search_document`; dimension validation |
| Jina embedder | `x/rag/embedder/jina` | Jina HTTP v1 | Offline scripted-server tests | Indexed embedding response ordering and dimension validation |
| Cohere/Jina/Voyage rerankers | `x/rag/reranker/{cohere,jina,voyage}` | provider HTTP APIs | Offline scripted-server tests | Scores are written into `Hit.Score`; duplicate or malformed indices are rejected/skipped |
| Webpage/tabular/cloud/platform loaders | `x/rag/loader/{webpage,tabular,notion,confluence,github,gcs,s3}` | service-specific | Offline scripted-server/unit tests | webpage readability-style extraction; tabular CSV/XLSX; S3 SigV4; GCS JSON API; platform REST loaders |
| kv-backed default retrieval | `rag` | any `kv.Store` | Existing package tests + loader contract | `ComponentLoader`, `SplitTransformer`, `IndexRetriever` adapt the existing loaders, splitter and hybrid retrieval |

Vector database adapters require callers to embed text first. They reject text-only and hybrid queries; use a reranker or the kv-backed retriever for lexical/hybrid retrieval.
