package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	t.Setenv("THREADS3_CONFIG_DIR", t.TempDir())
	var buf bytes.Buffer
	if err := run(context.Background(), false, &buf); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "memory_write") {
		t.Fatalf("output missing %q:\n%s", "memory_write", buf.String())
	}
}
