package agentkit

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"

	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/schema"
)

// randomUpdate draws an update exercising every AddMessages case: plain
// appends, replaced ids, RemoveAll and tool-result merges.
func randomUpdate(r *rand.Rand, next *int) []schema.Message {
	var up []schema.Message
	for range 1 + r.IntN(3) {
		*next++
		m := schema.Message{ID: fmt.Sprint("m", *next), Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: fmt.Sprint("t", *next)}}}
		switch r.IntN(8) {
		case 0:
			m.ID = fmt.Sprint("m", 1+r.IntN(*next)) // replaces an earlier one (or appends)
		case 1:
			m = schema.Message{ID: RemoveAll}
		case 2, 3:
			m.Role = schema.RoleUser
			m.Content = []schema.Block{{Type: schema.BlockToolResult, ToolCallID: fmt.Sprint("c", *next), Content: []schema.Block{{Type: schema.BlockText, Text: "r"}}}}
		case 4:
			m.ID = ""
		}
		up = append(up, m)
	}
	return up
}

// The cached, append-aware channel folds exactly like AddMessages: a
// graph applies one random update per superstep, through the kernel's
// reducer path, and the result must equal folding with AddMessages.
func TestMessagesFastPathMatchesAddMessages(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for trial := range 100 {
		var ups [][]schema.Message
		var want []schema.Message
		next := 0
		for range 30 {
			up := randomUpdate(r, &next)
			ups = append(ups, up)
			want = AddMessages(want, up)
		}
		step := 0
		g := kernel.New(Messages).AddNode("w", func(_ context.Context, s kernel.State) (*kernel.Command, error) {
			_ = Messages.Get(s) // reads go through the cache too
			up := ups[step]
			step++
			if step < len(ups) {
				return kernel.Goto("w", Messages.Set(up)), nil
			}
			return kernel.Goto(kernel.END, Messages.Set(up)), nil
		}).AddEdge(kernel.START, "w")
		run, err := g.Compile(kernel.WithRecursionLimit(100))
		if err != nil {
			t.Fatal(err)
		}
		res, err := run.Invoke(context.Background(), kernel.Thread(fmt.Sprint("t", trial)), kernel.Values())
		if err != nil {
			t.Fatal(err)
		}
		wj, _ := json.Marshal(want)
		gj, _ := json.Marshal(Messages.Get(res.State))
		if string(wj) != string(gj) {
			t.Fatalf("trial %d:\nfast %s\nfold %s", trial, gj, wj)
		}
		if raw, _ := res.State.Raw("messages"); !json.Valid(raw) {
			t.Fatalf("trial %d: invalid JSON %s", trial, raw)
		}
	}
}

// A reader changing the messages it got cannot change the state.
func TestMessagesReadsAreIsolated(t *testing.T) {
	orig := []schema.Message{{ID: "a", Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockToolResult, Content: []schema.Block{{Type: schema.BlockText, Text: "orig"}}}}}}
	var seen [][]schema.Message
	read := func(_ context.Context, s kernel.State) (*kernel.Command, error) {
		got := Messages.Get(s)
		seen = append(seen, Messages.Get(s))
		got[0].ID = "changed"
		got[0].Content[0].Content[0].Text = "changed"
		_ = append(got, schema.Message{ID: "extra"})
		return nil, nil
	}
	g := kernel.New(Messages).AddNode("r1", read).AddNode("r2", read).
		AddEdge(kernel.START, "r1").AddEdge("r1", "r2").AddEdge("r2", kernel.END)
	run, err := g.Compile()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Invoke(context.Background(), kernel.Thread("iso"), kernel.Values(Messages.Set(orig))); err != nil {
		t.Fatal(err)
	}
	for i, got := range seen {
		if !reflect.DeepEqual(got, orig) {
			t.Fatalf("read %d saw a change made through another reader: %+v", i, got)
		}
	}
}
