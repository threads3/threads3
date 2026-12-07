# rag — agent notes

Read `../AGENTS.md` first.

- `rag/` — retrieval on the kv store: loaders (`Loaders` by extension: txt/md/html/csv/json/jsonl/docx (`ExtractDOCX`, stdlib); `rag/pdf` adds .pdf when imported — ToUnicode/CID content-stream walker, `Extract` pages, `ErrNoText`, `Garbled`; the platform knowledge base uses both), `LoadFile`/`LoadDir`, `Splitter` (recursive, rune-safe, overlap), `Index{Store kv.Store, Namespace, Splitter}` (`Add` replaces a document's chunks, `Search` by the store's Embedder — pgvector on PG — or words, `Delete`), `SearchTool` (`search_documents`, numbered cited passages). `ComponentLoader`, `SplitTransformer` and `IndexRetriever` adapt the package to the portable `x/rag` component interfaces; vector-native indexing uses `x/rag` implementations/adapters. `integrations/embedding/openai` — OpenAI-compatible `/embeddings` client (`kv.Embedder`, batching).
