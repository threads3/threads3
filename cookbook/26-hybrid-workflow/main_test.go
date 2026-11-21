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
	for _, want := range []string{"[succeeded]", `"the threads3 agent framework"`, "report v2:"} {
		if !strings.Contains(buf.String(), want) {
			t.Fatalf("output lacks %q:\n%s", want, buf.String())
		}
	}
}
