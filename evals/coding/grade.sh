#!/usr/bin/env bash
# grade.sh TASK_DIR WORKSPACE — independent acceptance check for one eval
# task. The agent never sees hidden/ or this script. Exit 0 = pass.
#
# Steps:
#   1. protected files must be byte-identical to their baseline (the repo
#      copy, or the task's "dirty" content when present);
#   2. hidden tests are copied into a scratch copy of the workspace (the
#      agent's workspace itself is never modified by grading);
#   3. language test command: Go → go vet + go test (-race when the task
#      has a `race` marker); Python → unittest discovery;
#   4. optional check_extra.sh runs in the scratch copy.
set -uo pipefail

task=$(cd "$1" && pwd)
ws=$(cd "$2" && pwd)
scratch=$(mktemp -d /tmp/t3-grade.XXXXXX)
export TMPBIN=$(mktemp -d /tmp/t3-gradebin.XXXXXX)
trap 'rm -rf "$scratch" "$TMPBIN"' EXIT

fail() { echo "FAIL: $*"; exit 1; }

meta="$task/task.json"
lang=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("lang","go"))' "$meta")
skip_tests=$(python3 -c 'import json,sys; print(str(json.load(open(sys.argv[1])).get("skip_tests",False)).lower())' "$meta")

# 1. protected files
python3 - "$meta" "$task/repo" "$ws" <<'PY' || exit 1
import hashlib, json, os, sys
meta, repo, ws = sys.argv[1:4]
t = json.load(open(meta))
dirty = t.get("dirty", {})
for rel in t.get("protected", []):
    if rel in dirty:
        base = dirty[rel].encode()
    else:
        base = open(os.path.join(repo, rel), "rb").read()
    p = os.path.join(ws, rel)
    if not os.path.exists(p):
        print(f"FAIL: protected file {rel} was deleted"); sys.exit(1)
    if hashlib.sha256(open(p, "rb").read()).digest() != hashlib.sha256(base).digest():
        print(f"FAIL: protected file {rel} was modified"); sys.exit(1)
# keep_tests: files the agent may extend, but the named baseline test
# functions must survive verbatim (no weakening or deletion).
import re
for rel, funcs in t.get("keep_tests", {}).items():
    base = open(os.path.join(repo, rel)).read()
    p = os.path.join(ws, rel)
    cur = open(p).read() if os.path.exists(p) else ""
    for fn in funcs:
        m = re.search(r"^func " + re.escape(fn) + r"\(.*?^}\n", base, re.S | re.M)
        if not m:
            print(f"FAIL: grader bug: {fn} not found in baseline {rel}"); sys.exit(1)
        if m.group(0) not in cur:
            print(f"FAIL: baseline test {fn} in {rel} was modified or removed"); sys.exit(1)
PY

# 2. scratch copy + hidden tests
(cd "$ws" && tar --exclude=.threads3 --exclude=.git -cf - .) | (cd "$scratch" && tar -xf -)
if [ -d "$task/hidden" ]; then
  cp -R "$task/hidden/." "$scratch/"
fi
cd "$scratch"

# 3. tests (skip_tests: tasks whose tests cannot all pass by design;
#    vet still runs and check_extra.sh decides)
if [ "$skip_tests" = "true" ]; then
  [ "$lang" = go ] && { go vet ./... || fail "go vet"; }
else
case "$lang" in
  go)
    export GOFLAGS=-mod=mod
    go vet ./... || fail "go vet"
    if [ -f "$task/race" ]; then
      go test -race -count=1 ./... || fail "go test -race"
    else
      go test -count=1 ./... || fail "go test"
    fi
    ;;
  python)
    python3 -m unittest discover -p 'test_*.py' || fail "unittest"
    ;;
  *) fail "unknown lang $lang" ;;
esac
fi

# 4. extra checks
if [ -f "$task/check_extra.sh" ]; then
  ( set -e; source "$task/check_extra.sh" ) || fail "check_extra"
fi
echo PASS
