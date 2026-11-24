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
	for _, want := range []string{"a paragraph on goroutine", "a paragraph on select", "review 3 drafts", "approved: looks good"} {
		if !strings.Contains(buf.String(), want) {
			t.Fatalf("output lacks %q:\n%s", want, buf.String())
		}
	}
}
