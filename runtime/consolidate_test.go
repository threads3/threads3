package runtime_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/memory"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

func runText(t *testing.T, e *runtime.Engine, runID string) string {
	t.Helper()
	v, _ := e.Get(context.Background(), runID)
	var all strings.Builder
	for _, m := range v.Messages {
		for _, b := range m.Message.Content {
			all.WriteString(b.Text)
		}
	}
	return all.String()
}

// Design 22 F6: consolidation reviews the agent's finished sessions once
// (single-user host: no principal).
func TestConsolidateMemory(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: textMsg("sure, Friday works")},
		{Message: textMsg("saved 1 memory")},
		{Message: textMsg("hi Sam")},
		{Message: textMsg("saved 1 more")},
	}})
	e := newEngine(t, testStore(t), fm, regWith(t))
	ctx := context.Background()
	def := autoDef()
	r1, _ := e.Submit(ctx, runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("let's meet on Friday")})
	mustTerminal(t, e, r1.RunID, store.RunSucceeded)
	refs, err := e.ConsolidateMemory(ctx, def.Name, runtime.ConsolidateOptions{Model: "fake"})
	if err != nil || len(refs) != 1 {
		t.Fatalf("consolidate: %+v %v", refs, err)
	}
	mustTerminal(t, e, refs[0].RunID, store.RunSucceeded)
	v, _ := e.Get(ctx, refs[0].RunID)
	if in := v.Messages[0].Message.Content; !strings.Contains(in[len(in)-1].Text, "let's meet on Friday") {
		t.Fatalf("input: %+v", in)
	}
	if _, ok := v.Record.Definition.Extensions[runtime.ExtConsolidate]; !ok || v.Record.TaskID != runtime.ConsolidationTask(def.Name, "") || v.Record.Principal != "" {
		t.Fatalf("watermark not stored with the run: %+v", v.Record)
	}
	// nothing new after the stored watermark (the consolidation run itself is skipped)
	if refs, err := e.ConsolidateMemory(ctx, def.Name, runtime.ConsolidateOptions{Model: "fake"}); err != nil || len(refs) != 0 {
		t.Fatalf("second: %+v %v", refs, err)
	}
	// a new conversation: the next run reviews only it, without the earlier consolidation's context
	r2, _ := e.Submit(ctx, runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("call me Sam")})
	mustTerminal(t, e, r2.RunID, store.RunSucceeded)
	refs, err = e.ConsolidateMemory(ctx, def.Name, runtime.ConsolidateOptions{Model: "fake"})
	if err != nil || len(refs) != 1 {
		t.Fatalf("third: %+v %v", refs, err)
	}
	mustTerminal(t, e, refs[0].RunID, store.RunSucceeded)
	if s := runText(t, e, refs[0].RunID); !strings.Contains(s, "call me Sam") || strings.Contains(s, "Friday") {
		t.Fatalf("third run context: %s", s)
	}
}

// Multi-user host: each principal's sessions are consolidated by a run
// acting for that principal; Config.ConsolidatePrincipal filters.
func TestConsolidateMemoryPerPrincipal(t *testing.T) {
	st := testStore(t)
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: textMsg("ok")}, {Message: textMsg("ok")}, {Message: textMsg("ok")},
		{Message: textMsg("done")}, {Message: textMsg("done")},
	}})
	e, err := runtime.New(context.Background(), runtime.Config{Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fm}, Tools: tool.NewRegistry(), Workdir: t.TempDir(), Retry: fastRetry(),
		ConsolidatePrincipal: func(p string) bool { return !strings.HasPrefix(p, "share:") }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	ctx := runtime.WithPrincipal(context.Background(), "user:admin") // the caller never becomes the runs' principal
	def := autoDef()
	for p, text := range map[string]string{"user:alice": "Alice drinks tea", "user:bob": "Bob drinks coffee", "share:k:t": "visitor"} {
		r, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Principal: p, Input: runtime.TextInput(text)})
		mustTerminal(t, e, r.RunID, store.RunSucceeded)
	}
	refs, err := e.ConsolidateMemory(ctx, def.Name, runtime.ConsolidateOptions{})
	if err != nil || len(refs) != 2 {
		t.Fatalf("consolidate: %+v %v", refs, err)
	}
	seen := map[string]bool{}
	for _, ref := range refs {
		mustTerminal(t, e, ref.RunID, store.RunSucceeded)
		v, _ := e.Get(context.Background(), ref.RunID)
		p, s := v.Record.Principal, runText(t, e, ref.RunID)
		seen[p] = true
		own, other := "Alice", "Bob"
		if p == "user:bob" {
			own, other = other, own
		}
		if !strings.Contains(s, own) || strings.Contains(s, other) || strings.Contains(s, "visitor") || v.Record.TaskID != runtime.ConsolidationTask(def.Name, p) {
			t.Fatalf("%s run (%s): %s", p, v.Record.TaskID, s)
		}
	}
	if !seen["user:alice"] || !seen["user:bob"] {
		t.Fatalf("principals: %v", seen)
	}
}

// A per-user consolidation run writes only its principal's user memory,
// which other principals never see.
func TestUserOnlyMemoryWrites(t *testing.T) {
	st := testStore(t)
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("w1", "memory_write", json.RawMessage(`{"content":"shared fact","kind":"agent"}`))},
		{Message: toolMsg("w2", "memory_write", json.RawMessage(`{"content":"Alice prefers tea","kind":"user"}`))},
		{Message: textMsg("saved")},
		{Message: toolMsg("s1", "memory_search", json.RawMessage(`{"query":"tea"}`))},
		{Message: textMsg("nothing")},
		{Message: textMsg("hello Alice")},
	}})
	e := memEngine(t, st, fm)
	ctx := context.Background()
	def := memDef()
	mark, _ := json.Marshal(map[string]any{"through": "2026-01-01T00:00:00Z", "user_only": true})
	cons := def
	cons.Extensions = map[string]json.RawMessage{runtime.ExtConsolidate: mark}
	r, _ := e.Submit(ctx, runtime.SubmitRequest{Definition: cons, Principal: "user:alice", Input: runtime.TextInput("consolidate")})
	mustTerminal(t, e, r.RunID, store.RunSucceeded)
	v, _ := e.Get(ctx, r.RunID)
	if !v.Calls[0].Result.IsError || v.Calls[1].Result.IsError {
		t.Fatalf("writes: %+v / %+v", v.Calls[0].Result, v.Calls[1].Result)
	}
	all, _ := memory.NewProjectStore(st, "local").List(ctx, "")
	if len(all) != 1 || all[0].Kind != memory.PrincipalKind("user:alice") {
		t.Fatalf("stored: %+v", all)
	}
	b, _ := e.Submit(ctx, runtime.SubmitRequest{Definition: def, Principal: "user:bob", Input: runtime.TextInput("what does Alice drink?")})
	mustTerminal(t, e, b.RunID, store.RunSucceeded)
	if s := runText(t, e, b.RunID); strings.Contains(s, "prefers tea") {
		t.Fatalf("bob sees alice's memory: %s", s)
	}
	if v, _ := e.Get(ctx, b.RunID); !strings.Contains(v.Calls[0].Result.Content[0].Text, "no memories matched") {
		t.Fatalf("bob search: %+v", v.Calls[0].Result)
	}
	a, _ := e.Submit(ctx, runtime.SubmitRequest{Definition: agent.Definition{Name: def.Name, Tools: def.Tools, Model: "fake", Policy: def.Policy}, Principal: "user:alice", Input: runtime.TextInput("hi")})
	mustTerminal(t, e, a.RunID, store.RunSucceeded)
	if s := runText(t, e, a.RunID); !strings.Contains(s, "Alice prefers tea") {
		t.Fatalf("alice's first run misses her memory: %s", s)
	}
}
