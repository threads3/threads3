package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"
)

func TestRun(t *testing.T) {
	t.Setenv("THREADS3_CONFIG_DIR", t.TempDir())
	var buf bytes.Buffer
	if err := run(context.Background(), strings.NewReader("approved\n"), &buf, 5*time.Millisecond, 10*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"finding-A", "finding-B", "[succeeded]", "approved"} {
		if !strings.Contains(buf.String(), want) {
			t.Fatalf("output lacks %q:\n%s", want, buf.String())
		}
	}
}
