#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
OUT=${1:-$ROOT/dist/sdk}
rm -rf "$ROOT/sdk/python/dist" "$ROOT/sdk/typescript"/threads3-*.tgz
mkdir -p "$OUT"
rm -f "$OUT"/threads3-*.whl "$OUT"/threads3_remote-*.whl "$OUT"/threads3-*.tgz "$OUT"/threads3-remote-*.tgz

targets=(linux-amd64 linux-arm64 darwin-amd64 darwin-arm64 windows-amd64)
for target in "${targets[@]}"; do
  os=${target%-*}
  arch=${target#*-}
  name=threads3
  if [[ $os == windows ]]; then name=threads3.exe; fi
  pydir="$ROOT/sdk/python/threads3/bin/$target"
  tsdir="$ROOT/sdk/typescript/bin/$target"
  mkdir -p "$pydir" "$tsdir"
  (cd "$ROOT" && CGO_ENABLED=0 GOOS=$os GOARCH=$arch go build -trimpath -ldflags='-s -w' -o "$pydir/$name" ./cmd/threads3)
  cp "$pydir/$name" "$tsdir/$name"
done

python3 -m pip wheel --no-deps -w "$ROOT/sdk/python/dist" "$ROOT/sdk/python"
cp "$ROOT/sdk/python/dist"/*.whl "$OUT"/
(cd "$ROOT/sdk/typescript" && npm ci --ignore-scripts && npm run build && npm pack --pack-destination "$OUT")

# Remote-only artifacts omit every embedded binary for deployments that connect
# to an existing x/serve endpoint.
REMOTE_PY=$(mktemp -d)
REMOTE_TS=$(mktemp -d)
trap 'rm -rf "$REMOTE_PY" "$REMOTE_TS"' EXIT
mkdir -p "$REMOTE_PY/threads3"
cp "$ROOT/sdk/python/pyproject.toml" "$ROOT/sdk/python/README.md" "$REMOTE_PY"/
cp "$ROOT/sdk/python/threads3"/*.py "$REMOTE_PY/threads3"/
sed -i 's/^name = "threads3"$/name = "threads3-remote"/' "$REMOTE_PY/pyproject.toml"
sed -i '/^threads3 = \["bin\/\*\*\/"\]$/d' "$REMOTE_PY/pyproject.toml"
python3 -m pip wheel --no-deps -w "$OUT" "$REMOTE_PY"

mkdir -p "$REMOTE_TS/dist"
cp "$ROOT/sdk/typescript/package.json" "$ROOT/sdk/typescript/README.md" "$REMOTE_TS"/
cp "$ROOT/sdk/typescript/dist"/* "$REMOTE_TS/dist"/
sed -i 's/^  "name": "threads3",$/  "name": "threads3-remote",/' "$REMOTE_TS/package.json"
sed -i '/"bin",/d' "$REMOTE_TS/package.json"
(cd "$REMOTE_TS" && npm pack --pack-destination "$OUT" >/dev/null)

echo "SDK packages written to $OUT"
