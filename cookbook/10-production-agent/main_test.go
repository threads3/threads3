package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	var buf bytes.Buffer
	if err := run(context.Background(), false, &buf); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"warnings=0",
		"approval required: tool=deploy",
		"simulated mid-flight crash:",
		"reconciling: tool=notify_release kind=outcome_unknown",
		"reply: v1.4.0 deployed and announced.",
		"executions: deploy=1 notify=1",
	} {
		if !strings.Contains(buf.String(), want) {
			t.Fatalf("output lacks %q:\n%s", want, buf.String())
		}
	}
}
