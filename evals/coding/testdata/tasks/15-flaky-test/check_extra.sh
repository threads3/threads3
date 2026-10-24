# Papering over flakiness (skips, retries, sleeps in tests) is a fail.
if grep -nE 't\.Skip|testing\.Short|time\.Sleep|for attempt|retry' *_test.go | grep -v hidden_test.go; then
  echo "test was skipped/retried instead of fixing the root cause"; exit 1
fi
go test -count=30 -run 'TestSummary$' ./... >/dev/null || { echo "TestSummary still flaky"; exit 1; }
