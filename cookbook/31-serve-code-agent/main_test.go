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
	if !strings.Contains(buf.String(), "tool weather ran") || !strings.Contains(buf.String(), "[succeeded] It is 4°C") {
		t.Fatalf("output:\n%s", buf.String())
	}
}
