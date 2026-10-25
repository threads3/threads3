package runtime_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// dupMsg builds an assistant message with two tool_use blocks sharing
// one provider call id.
func dupMsg(callID, name string) *schema.Message {
	return &schema.Message{ID: "m-dup-" + callID, Role: schema.RoleAssistant,
		Content: []schema.Block{
			{Type: schema.BlockToolUse, ToolCallID: callID, ToolName: name, Input: json.RawMessage(`{"x":1}`)},
			{Type: schema.BlockToolUse, ToolCallID: callID, ToolName: name, Input: json.RawMessage(`{"x":2}`)},
		},
		StopReason: schema.StopToolUse}
}

// resultIDs pulls the tool_result ids the next request carries.
func resultIDs(m *fake.Model) []string {
	reqs := m.Requests()
	if len(reqs) < 2 {
		return nil
	}
	var ids []string
	for _, msg := range reqs[1].Messages {
		for _, b := range msg.Content {
			if b.Type == schema.BlockToolResult {
				ids = append(ids, b.ToolCallID)
			}
		}
	}
	return ids
}

// (a) Two tool_use blocks with the same provider id in one message: both
// execute, get distinct ids, and the next request pairs each result to
// its own persisted id.
func TestCallIDDupInMessage(t *testing.T) {
	st := testStore(t)
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: dupMsg("c1", "f")},
		{Message: textMsg("done")},
	}})
	e := newEngine(t, st, fm, regWith(t, funcTool("f", tool.EffectReadOnly,
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("ok", false), nil
		})))
	ref, err := e.Submit(waitCtx(t), runtime.SubmitRequest{
		Definition: autoDef("f"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	v, err := e.WaitTerminal(waitCtx(t), ref.RunID)
	if err != nil || v.Record.Status != store.RunSucceeded {
		t.Fatalf("run: %v %+v", err, v.Record.Status)
	}
	if len(v.Calls) != 2 {
		t.Fatalf("calls = %d", len(v.Calls))
	}
	ids := map[string]bool{}
	kept := 0
	for _, c := range v.Calls {
		if ids[c.CallID] {
			t.Fatalf("still duplicated: %s", c.CallID)
		}
		ids[c.CallID] = true
		if c.CallID == "c1" {
			kept++
		}
		if c.Status != store.CallSucceeded {
			t.Fatalf("call %s status %s", c.CallID, c.Status)
		}
	}
	// first occurrence keeps the provider id; only the later dup is rewritten
	if kept != 1 {
		t.Fatalf("kept %d verbatim c1", kept)
	}
	got := resultIDs(fm)
	if len(got) != 2 || !ids[got[0]] || !ids[got[1]] {
		t.Fatalf("tool_result pairing: %v want %v", got, ids)
	}
}

// (b) The same provider id in two runs (and two scopes) succeeds.
func TestCallIDReusedAcrossRuns(t *testing.T) {
	st := testStore(t)
	// one fake serves all three runs: two scripted steps each, all
	// proposing the same provider id "c1"
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "f", json.RawMessage(`{}`))},
		{Message: textMsg("done")},
		{Message: toolMsg("c1", "f", json.RawMessage(`{}`))},
		{Message: textMsg("done")},
		{Message: toolMsg("c1", "f", json.RawMessage(`{}`))},
		{Message: textMsg("done")}}})
	e := newEngine(t, st, fm, regWith(t, funcTool("f", tool.EffectReadOnly,
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("ok", false), nil
		})))
	run := func(t *testing.T, ctx context.Context) runtime.RunView {
		ref, err := e.Submit(ctx, runtime.SubmitRequest{
			Definition: autoDef("f"), Input: runtime.TextInput("go")})
		if err != nil {
			t.Fatal(err)
		}
		v, err := e.WaitTerminal(ctx, ref.RunID)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	v1 := run(t, waitCtx(t))
	v2 := run(t, waitCtx(t))                             // same scope
	v3 := run(t, runtime.WithScope(waitCtx(t), "other")) // other scope
	for _, v := range []runtime.RunView{v1, v2, v3} {
		if v.Record.Status != store.RunSucceeded {
			t.Fatalf("run %s: %s err=%v", v.Record.ID, v.Record.Status, v.Record.Error)
		}
	}
	// first keeps c1; later runs get rewritten ids
	if v1.Calls[0].CallID != "c1" {
		t.Fatalf("first run id = %s", v1.Calls[0].CallID)
	}
	if v2.Calls[0].CallID == "c1" || v3.Calls[0].CallID == "c1" {
		t.Fatal("reused id not rewritten")
	}
}

// (c) Empty and invalid provider ids are rewritten and paired.
func TestCallIDInvalid(t *testing.T) {
	st := testStore(t)
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{ID: "m1", Role: schema.RoleAssistant,
			Content: []schema.Block{
				{Type: schema.BlockToolUse, ToolCallID: "", ToolName: "f", Input: json.RawMessage(`{}`)},
				{Type: schema.BlockToolUse, ToolCallID: "call 0/x", ToolName: "f", Input: json.RawMessage(`{}`)},
			},
			StopReason: schema.StopToolUse}},
		{Message: textMsg("done")}}})
	e := newEngine(t, st, fm, regWith(t, funcTool("f", tool.EffectReadOnly,
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("ok", false), nil
		})))
	ref, err := e.Submit(waitCtx(t), runtime.SubmitRequest{
		Definition: autoDef("f"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	v, err := e.WaitTerminal(waitCtx(t), ref.RunID)
	if err != nil || v.Record.Status != store.RunSucceeded {
		t.Fatalf("run: %v %+v", err, v.Record.Status)
	}
	for _, c := range v.Calls {
		if c.CallID == "" || c.CallID == "call 0/x" {
			t.Fatalf("bad id kept: %q", c.CallID)
		}
	}
	got := resultIDs(fm)
	if len(got) != 2 {
		t.Fatalf("tool_result count: %v", got)
	}
	if got[0] != v.Calls[0].CallID || got[1] != v.Calls[1].CallID {
		t.Fatalf("pairing: %v vs %v", got, v.Calls)
	}
}

// (d) A well-formed provider id passes through untouched.
func TestCallIDKept(t *testing.T) {
	st := testStore(t)
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("call_4fQz9-AbCdEf", "f", json.RawMessage(`{}`))},
		{Message: textMsg("done")}}})
	e := newEngine(t, st, fm, regWith(t, funcTool("f", tool.EffectReadOnly,
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("ok", false), nil
		})))
	ref, err := e.Submit(waitCtx(t), runtime.SubmitRequest{
		Definition: autoDef("f"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	v, err := e.WaitTerminal(waitCtx(t), ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if v.Calls[0].CallID != "call_4fQz9-AbCdEf" {
		t.Fatalf("id rewritten: %s", v.Calls[0].CallID)
	}
}
