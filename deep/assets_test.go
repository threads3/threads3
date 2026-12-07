package deep_test

import (
	"encoding/json"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/assets"
	"github.com/threads3/threads3/assets/agentmw"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

func TestAssetRefsRecordedForMainAndSubAgents(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{
			{Type: schema.BlockToolUse, ToolCallID: "t1", ToolName: "task", Input: json.RawMessage(`{"description":"a","subagent_type":"general-purpose"}`)},
		}}},
		text("child report"),
		text("done"),
	}})
	store := log.NewMemory()
	ref := assets.Ref{Kind: "prompt", Name: "system", Version: "1", Digest: assets.Digest([]byte("prompt"))}
	a, err := deep.New(m, deep.WithSessionStore(store), deep.WithAssetRefs(ref))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	res, err := a.Invoke(ctx, "t", deep.Prompt("delegate"))
	if err != nil {
		t.Fatal(err)
	}
	count := func(thread string) int {
		h, err := store.Open(ctx, thread, log.ReadOnly)
		if err != nil {
			t.Fatal(err)
		}
		defer h.Close()
		es, err := log.All(ctx, h)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, e := range es {
			if agentmw.RecordEntry.Is(e) {
				n++
			}
		}
		return n
	}
	parent, child := count(res.Thread), count(res.Thread+"/task/t1")
	if parent != 2 || child != 1 {
		t.Fatalf("parent/child asset entries = %d/%d", parent, child)
	}
}

func TestAssetRefsRecordedForPrebuiltSubAgent(t *testing.T) {
	mainModel := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{
			{Type: schema.BlockToolUse, ToolCallID: "t1", ToolName: "task", Input: json.RawMessage(`{"description":"a","subagent_type":"specialist"}`)},
		}}},
		text("done"),
	}})
	childModel := fake.New(fake.Config{Steps: []fake.Step{text("child report")}})
	store := log.NewMemory()
	child, err := agent.New(agent.Config{Name: "specialist", Model: childModel, Store: store})
	if err != nil {
		t.Fatal(err)
	}
	ref := assets.Ref{Kind: "prompt", Name: "system", Version: "1", Digest: assets.Digest([]byte("prompt"))}
	a, err := deep.New(mainModel, deep.WithSessionStore(store), deep.WithAssetRefs(ref),
		deep.WithSubAgents(deep.SubAgent{Name: "specialist", Description: "specialist", Agent: child}))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	res, err := a.Invoke(ctx, "t", deep.Prompt("delegate"))
	if err != nil {
		t.Fatal(err)
	}
	h, err := store.Open(ctx, res.Thread+"/task/t1", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	es, err := log.All(ctx, h)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, e := range es {
		if agentmw.RecordEntry.Is(e) {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("prebuilt child asset entries = %d", n)
	}
}

func TestAssetRefsMergeWithPrebuiltSubAgentRecorder(t *testing.T) {
	mainModel := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{
			{Type: schema.BlockToolUse, ToolCallID: "t1", ToolName: "task", Input: json.RawMessage(`{"description":"a","subagent_type":"specialist"}`)},
		}}},
		text("done"),
	}})
	childModel := fake.New(fake.Config{Steps: []fake.Step{text("child report")}})
	store := log.NewMemory()
	childRef := assets.Ref{Kind: "prompt", Name: "child", Version: "1", Digest: assets.Digest([]byte("child"))}
	child, err := agent.New(agent.Config{Name: "specialist", Model: childModel, Store: store, Middleware: []agent.Middleware{agentmw.New(childRef)}})
	if err != nil {
		t.Fatal(err)
	}
	parentRef := assets.Ref{Kind: "prompt", Name: "parent", Version: "1", Digest: assets.Digest([]byte("parent"))}
	a, err := deep.New(mainModel, deep.WithSessionStore(store), deep.WithAssetRefs(parentRef),
		deep.WithSubAgents(deep.SubAgent{Name: "specialist", Description: "specialist", Agent: child}))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	res, err := a.Invoke(ctx, "t", deep.Prompt("delegate"))
	if err != nil {
		t.Fatal(err)
	}
	h, err := store.Open(ctx, res.Thread+"/task/t1", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	es, err := log.All(ctx, h)
	if err != nil {
		t.Fatal(err)
	}
	var records []agentmw.Record
	for _, e := range es {
		if agentmw.RecordEntry.Is(e) {
			rec, err := agentmw.RecordEntry.Decode(e)
			if err != nil {
				t.Fatal(err)
			}
			records = append(records, rec)
		}
	}
	if len(records) != 1 || len(records[0].Refs) != 2 {
		t.Fatalf("child asset records = %#v", records)
	}
	names := map[string]bool{}
	for _, ref := range records[0].Refs {
		names[ref.Name] = true
	}
	if !names["child"] || !names["parent"] {
		t.Fatalf("merged refs = %#v", records[0].Refs)
	}
}
