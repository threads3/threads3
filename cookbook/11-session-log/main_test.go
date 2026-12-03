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
		"turn 1: Export with `threads3 export`",
		"turn 2 (after restart): Yes — csv keeps formulas",
		"branch: Import with `threads3 import`",
		"audit support-main: 4 messages",
		"audit support-branch: 4 messages",
	} {
		if !strings.Contains(buf.String(), want) {
			t.Fatalf("output lacks %q:\n%s", want, buf.String())
		}
	}
}
