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
	for _, want := range []string{"threads: [release-1]", "1 pending approval(s)"} {
		if !strings.Contains(buf.String(), want) {
			t.Fatalf("output lacks %q:\n%s", want, buf.String())
		}
	}
}
