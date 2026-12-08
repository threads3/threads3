#!/usr/bin/env bash
# release-check.sh — pre-release hygiene checks for the standalone threads3
# framework repository: version / CHANGELOG alignment, sub-module version pins,
# API golden files, doc checks, layering checks, and broken-link guard.
set -euo pipefail

cd "$(dirname "$0")/.."

ver=$(sed -n 's/^const Version = "\(.*\)"$/\1/p' version/version.go)
if [[ -z $ver ]]; then
	echo "FAIL: could not read version.Version from version/version.go" >&2
	exit 1
fi
echo "==> Checking framework version $ver"
for f in sdk/python/pyproject.toml sdk/typescript/package.json; do
	if ! grep -q "$ver" "$f"; then
		echo "FAIL: $f is not aligned with framework version $ver" >&2
		exit 1
	fi
done

# 1. Version & CHANGELOG test
go test -count=1 ./version/

# 2. Sub-modules must require a released framework version (never v0.0.0)
submods=(
	integrations/store/sqlite
	integrations/store/postgres
	integrations/store/mysql
	deep/interpreter
	rag/pdf
	integrations/otel/otelsdk
	integrations/sandbox/modal
	x/rag/indexer/pgvector
	x/rag/indexer/qdrant
	x/rag/indexer/milvus
	x/rag/indexer/chroma
	x/rag/indexer/elasticsearch
	x/rag/indexer/redis
	x/rag/indexer/weaviate
	x/rag/embedder/cohere
	x/rag/embedder/voyage
	x/rag/embedder/jina
	x/rag/reranker/cohere
	x/rag/reranker/voyage
	x/rag/reranker/jina
	x/rag/loader/webpage
	x/rag/loader/tabular
	x/rag/loader/notion
	x/rag/loader/confluence
	x/rag/loader/github
	x/rag/loader/gcs
	x/rag/loader/s3
)
for m in "${submods[@]}"; do
	if [[ ! -f "$m/go.mod" ]]; then
		echo "FAIL: missing sub-module $m/go.mod" >&2
		exit 1
	fi
	if grep -q 'github.com/threads3/threads3 v0\.0\.0' "$m/go.mod"; then
		echo "FAIL: $m/go.mod requires github.com/threads3/threads3 v0.0.0" >&2
		exit 1
	fi
done

# 3. No monorepo-relative links or removed CLI commands in public docs
for doc in README.md CONTRIBUTING.md docs/README.md docs/migration.md docs/guides.md docs/deep-middleware.md cookbook/README.md; do
	if grep -nE '(\.\./runtime|threads3/cmd/threads3|threads3 new |threads3 inspect )' "$doc"; then
		echo "FAIL: stale monorepo/CLI reference in $doc" >&2
		exit 1
	fi
done

# 4. Legal & metadata files present
for f in LICENSE NOTICE SECURITY.md CONTRIBUTING.md CODE_OF_CONDUCT.md CHANGELOG.md; do
	if [[ ! -s "$f" ]]; then
		echo "FAIL: missing or empty $f" >&2
		exit 1
	fi
done

# 5. API pins, doc checks, layering invariants and generated SDK wire types
echo "==> Running apicheck, doccheck, layering and SDK generation checks"
go test -count=1 ./internal/apicheck ./internal/doccheck ./internal/layering
./scripts/check-sdk-generated.sh

echo "OK: release-check passed for v$ver (${#submods[@]} sub-modules)"
