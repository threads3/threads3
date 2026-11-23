# framework rag — agent notes

Moved from `framework/AGENTS.md` (read that first).

- `rag/` — retrieval on the kernel store: loaders (`Loaders` by extension: txt/md/html/csv/json/jsonl/docx (`ExtractDOCX`, stdlib); `rag/pdf` adds .pdf when imported — ToUnicode/CID content-stream walker, `Extract` pages, `ErrNoText`, `Garbled`; the platform knowledge base uses both), `LoadFile`/`LoadDir`, `Splitter` (recursive, rune-safe, overlap), `Index{Store kvstore.Store, Namespace, Splitter}` (`Add` replaces a document's chunks, `Search` by the store's Embedder — pgvector on PG — or words, `Delete`), `SearchTool` (`search_documents`, numbered cited passages). `integrations/embedding/openai` — OpenAI-compatible `/embeddings` client (`kvstore.Embedder`, batching).
