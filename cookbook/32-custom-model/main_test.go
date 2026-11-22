package main

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/model/modeltest"
	"github.com/threads3/threads3/schema"
)

func TestRun(t *testing.T) {
	var buf bytes.Buffer
	if err := run(context.Background(), false, &buf); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"routed to small", "Paris."} {
		if !strings.Contains(buf.String(), want) {
			t.Fatalf("output lacks %q:\n%s", want, buf.String())
		}
	}
}

// The router keeps the stream contract every model must keep.
func TestRouterKeepsTheModelContract(t *testing.T) {
	m := router(fake.Script(fake.Reply("short")), fake.Script(fake.Reply("long")), func(string) {})
	msg, _ := modeltest.Stream(t, m, &model.Request{Messages: []schema.Message{{Role: schema.RoleUser,
		Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}}})
	if schema.Text(msg.Content) != "short" {
		t.Fatalf("reply %q", schema.Text(msg.Content))
	}
}
