#!/usr/bin/env bash
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
python3 "$ROOT/sdk/schema/generate.py" "$TMP"
diff -u "$ROOT/sdk/python/threads3/types_generated.py" "$TMP/python/types_generated.py"
diff -u "$ROOT/sdk/typescript/src/types_generated.ts" "$TMP/typescript/types_generated.ts"
