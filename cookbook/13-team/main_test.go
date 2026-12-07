package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func TestRunOffline(t *testing.T) {
	var out bytes.Buffer
	if err := run(context.Background(), false, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "ensemble:") || !strings.Contains(out.String(), "swarm: specialist") {
		t.Fatalf("output %q", out.String())
	}
}
