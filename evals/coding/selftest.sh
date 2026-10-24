#!/usr/bin/env bash
# selftest.sh — validates the eval set itself: for every task the
# untouched baseline must FAIL grading and the reference solution must
# PASS. Run after editing any task.
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
rc=0
for task in "$here"/testdata/tasks/*/; do
  id=$(basename "$task")
  ws=$(mktemp -d /tmp/t3-self.XXXXXX)
  cp -R "$task/repo/." "$ws/"
  python3 - "$task/task.json" "$ws" <<'PY'
import json, os, sys
t = json.load(open(sys.argv[1]))
for rel, body in t.get("dirty", {}).items():
    open(os.path.join(sys.argv[2], rel), "w").write(body)
PY
  : > /tmp/t3-self-empty-msg
  if FINAL_MESSAGE_FILE=/tmp/t3-self-empty-msg "$here/grade.sh" "$task" "$ws" >/dev/null 2>&1; then
    echo "BAD  $id: baseline passes grading"; rc=1
  else
    cp -R "$task/reference/." "$ws/"
    msg=/tmp/t3-self-empty-msg
    [ -f "$task/reference_message.txt" ] && msg="$task/reference_message.txt"
    if out=$(FINAL_MESSAGE_FILE="$msg" "$here/grade.sh" "$task" "$ws" 2>&1); then
      echo "ok   $id"
    else
      echo "BAD  $id: reference fails grading"; echo "$out" | tail -5; rc=1
    fi
  fi
  rm -rf "$ws"
done
exit $rc
