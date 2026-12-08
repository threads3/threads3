#!/usr/bin/env bash
# bump-version.sh — updates version/version.go and aligns all optional
# sub-module go.mod requirements on github.com/threads3/threads3 to vX.Y.Z.
#
# Usage: ./scripts/bump-version.sh 0.4.0
set -euo pipefail

if [[ $# -ne 1 ]]; then
	echo "usage: $0 <version>  (e.g. 0.4.0 or v0.4.0)" >&2
	exit 1
fi

ver="${1#v}"
if [[ ! $ver =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
	echo "FAIL: invalid semver $1" >&2
	exit 1
fi

cd "$(dirname "$0")/.."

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

perl -pi -e "s/^const Version = \".*\"\$/const Version = \"$ver\"/" version/version.go
perl -pi -e "s/^version = \".*\"\$/version = \"$ver\"/" sdk/python/pyproject.toml
perl -pi -e "s/^__version__ = \".*\"\$/__version__ = \"$ver\"/" sdk/python/threads3/__init__.py
perl -pi -e "s/^  \"version\": \".*\",\$/  \"version\": \"$ver\",/" sdk/typescript/package.json
python3 - "$ver" <<'PYLOCK'
import json
import sys

path = "sdk/typescript/package-lock.json"
with open(path, encoding="utf-8") as f:
    lock = json.load(f)
lock["version"] = sys.argv[1]
root = lock.get("packages", {}).get("")
if not isinstance(root, dict):
    raise SystemExit("package-lock.json is missing packages['']")
root["version"] = sys.argv[1]
with open(path, "w", encoding="utf-8") as f:
    json.dump(lock, f, indent=2)
    f.write("\n")
PYLOCK
echo "Updated version/version.go and SDK package versions -> $ver"

for m in "${submods[@]}"; do
	modfile="$m/go.mod"
	if [[ ! -f $modfile ]]; then
		echo "FAIL: missing $modfile" >&2
		exit 1
	fi
	perl -pi -e "s#(github\\.com/threads3/threads3) v[0-9]+\\.[0-9]+\\.[0-9]+(?:-[0-9A-Za-z.-]+)?#\\1 v$ver#g" "$modfile"
	echo "Updated $modfile -> github.com/threads3/threads3 v$ver"
done

cat <<EOF

Next steps:
  1. Add a "## [$ver] - $(date +%Y-%m-%d)" section to CHANGELOG.md.
  2. Run ./scripts/release-check.sh.
  3. Commit and tag the main module and sub-modules:
       git tag v$ver
$(for m in "${submods[@]}"; do echo "       git tag $m/v$ver"; done)
EOF
