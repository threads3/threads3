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
		"- /etc/",
		"loaded: kb, guard, audit",
		"answer: Use threads3 export",
		"audit: kb_search:ok read_file:denied\n",
		"after unloading guard: kb_search:ok read_file:denied read_file:error",
	} {
		if !strings.Contains(buf.String(), want) {
			t.Fatalf("output lacks %q:\n%s", want, buf.String())
		}
	}
}
