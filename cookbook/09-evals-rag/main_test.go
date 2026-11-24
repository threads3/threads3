package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func TestOffline(t *testing.T) {
	var buf bytes.Buffer
	if err := run(context.Background(), false, &buf); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "pass_rate=100%") {
		t.Fatalf("unexpected output: %s", buf.String())
	}
}
