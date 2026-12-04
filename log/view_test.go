package log_test

import (
	"context"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/log/logtest"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

func ptr(s string) *string { return &s }

func texts(v log.View) []string {
	out := make([]string, len(v.Messages))
	for i, m := range v.Messages {
		out[i] = schema.Text(m.Content)
	}
	return out
}

type fixture struct {
	t   *testing.T
	ctx context.Context
	h   log.Handle
}

func newFixture(t *testing.T) *fixture {
	h, err := log.NewMemory().Create(context.Background(), log.Header{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })
	return &fixture{t: t, ctx: context.Background(), h: h}
}

func (f *fixture) add(es ...log.Entry) []log.Entry {
	f.t.Helper()
	out, err := f.h.Append(f.ctx, es...)
	if err != nil {
		f.t.Fatal(err)
	}
	return out
}

func (f *fixture) view() log.View {
	f.t.Helper()
	v, err := log.Load(f.ctx, f.h)
	if err != nil {
		f.t.Fatal(err)
	}
	return v
}

func TestViewMessagesAndSystem(t *testing.T) {
	f := newFixture(t)
	first := f.add(log.System.MustNew(log.SystemPatch{
		Sections:   []log.SectionPatch{{Name: "base", Text: ptr("You are helpful.")}, {Name: "cwd", Text: ptr("cwd: /a")}},
		ToolsAdded: []model.ToolDef{{Name: "read"}, {Name: "write"}},
	}))[0]
	f.add(log.Model.MustNew(log.ModelChange{Model: "m1"}),
		logtest.Msg(schema.RoleUser, "q"),
		log.Injected.MustNew(log.InjectedMessage{Source: "skill", Message: schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "skill text"}}}}),
		log.System.MustNew(log.SystemPatch{
			Sections:     []log.SectionPatch{{Name: "cwd", Text: nil}, {Name: "skills", Text: ptr("skills: x")}, {Name: "base", Text: ptr("Be brief.")}},
			ToolsRemoved: []string{"write"},
			ToolsAdded:   []model.ToolDef{{Name: "read", Description: "v2"}},
		}),
		log.Label.MustNew(log.LabelData{Target: first.ID, Label: "start"}),
		log.Model.MustNew(log.ModelChange{Model: "m2"}),
		logtest.Msg(schema.RoleAssistant, "a"),
	)
	v := f.view()
	if got := texts(v); !reflect.DeepEqual(got, []string{"q", "skill text", "a"}) {
		t.Fatalf("messages %q", got)
	}
	if v.System.Prompt() != "Be brief.\n\nskills: x" {
		t.Fatalf("prompt %q", v.System.Prompt())
	}
	if len(v.System.Tools) != 1 || v.System.Tools[0].Description != "v2" {
		t.Fatalf("tools %+v", v.System.Tools)
	}
	if v.Model.Model != "m2" || len(v.Sources) != 3 || v.Messages[0].ID != "" {
		t.Fatalf("model %q sources %v", v.Model.Model, v.Sources)
	}
}

func TestViewCompaction(t *testing.T) {
	f := newFixture(t)
	es := f.add(log.System.MustNew(log.SystemPatch{Sections: []log.SectionPatch{{Name: "base", Text: ptr("old prompt")}}}),
		logtest.Msg(schema.RoleUser, "q1"), logtest.Msg(schema.RoleAssistant, "a1"),
		logtest.Msg(schema.RoleUser, "q2"), logtest.Msg(schema.RoleAssistant, "a2"))
	f.add(log.Compaction.MustNew(log.CompactionData{Summary: "talked about 1", FirstKept: es[3].ID}))
	f.add(logtest.Msg(schema.RoleUser, "q3"))
	v := f.view()
	if got := texts(v); !reflect.DeepEqual(got, []string{"talked about 1", "q2", "a2", "q3"}) {
		t.Fatalf("messages %q", got)
	}
	if v.Messages[0].Content[0].Source != log.SourceSummary || v.System.Prompt() != "old prompt" {
		t.Fatalf("summary %+v prompt %q", v.Messages[0], v.System.Prompt())
	}

	// a later compaction with a complete system state and nothing kept
	f.add(log.Compaction.MustNew(log.CompactionData{Summary: "all of it", System: &log.SystemState{Sections: []log.Section{{Name: "base", Text: "new prompt"}}}}))
	f.add(logtest.Msg(schema.RoleUser, "q4"))
	v = f.view()
	if got := texts(v); !reflect.DeepEqual(got, []string{"all of it", "q4"}) || v.System.Prompt() != "new prompt" {
		t.Fatalf("messages %q prompt %q", got, v.System.Prompt())
	}
	// the log keeps everything
	if all, _ := log.All(f.ctx, f.h); len(all) != 9 {
		t.Fatalf("log has %d entries", len(all))
	}
}

func TestViewContextEditsAreBranchRelative(t *testing.T) {
	f := newFixture(t)
	es := f.add(logtest.Msg(schema.RoleUser, "q"), logtest.Msg(schema.RoleAssistant, "long tool output"))
	edit := f.add(log.ContextEdit.MustNew(log.ContextEditData{Target: es[1].ID, Content: []schema.Block{{Type: schema.BlockText, Text: "[cleared]"}}}))[0]
	f.add(log.ContextEdit.MustNew(log.ContextEditData{Target: es[0].ID, Omit: true}))
	if got := texts(f.view()); !reflect.DeepEqual(got, []string{"[cleared]"}) {
		t.Fatalf("edited %q", got)
	}
	// a branch from before the edits sees the original entries
	if err := f.h.SetLeaf(es[1].ID); err != nil {
		t.Fatal(err)
	}
	f.add(log.BranchSummary.MustNew(log.BranchSummaryData{From: edit.ID, Summary: "tried clearing"}))
	if got := texts(f.view()); !reflect.DeepEqual(got, []string{"q", "long tool output", "tried clearing"}) {
		t.Fatalf("other branch %q", got)
	}
}

func TestViewCombinesMessagesLikeAddMessages(t *testing.T) {
	f := newFixture(t)
	result := func(id string) log.Entry {
		return log.Message.MustNew(schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockToolResult, ToolCallID: id}}})
	}
	f.add(log.Message.MustNew(schema.Message{ID: "u", Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "draft"}}}),
		log.Message.MustNew(schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{
			{Type: schema.BlockToolUse, ToolCallID: "c1"}, {Type: schema.BlockToolUse, ToolCallID: "c2"}, {Type: schema.BlockToolUse, ToolCallID: "c3"}}}),
		// results arrive as the calls finish, not in call order
		result("c3"), result("c1"), result("c2"),
		// a message with an existing id replaces it in place
		log.Message.MustNew(schema.Message{ID: "u", Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "final"}}}))
	v := f.view()
	if len(v.Messages) != 3 || schema.Text(v.Messages[0].Content) != "final" {
		t.Fatalf("messages %+v", v.Messages)
	}
	var order []string
	for _, b := range v.Messages[2].Content {
		order = append(order, b.ToolCallID)
	}
	if !reflect.DeepEqual(order, []string{"c1", "c2", "c3"}) {
		t.Fatalf("merged results in order %v", order)
	}
}

func TestInterruptedAndClosers(t *testing.T) {
	f := newFixture(t)
	turn := f.add(log.TurnStart.MustNew(log.TurnStartData{}))[0]
	f.add(logtest.Msg(schema.RoleUser, "go"),
		log.Message.MustNew(schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{
			{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "read"},
			{Type: schema.BlockToolUse, ToolCallID: "c2", ToolName: "send_mail"},
			{Type: schema.BlockToolUse, ToolCallID: "c3", ToolName: "grep"},
		}}),
		log.ToolDispatch.MustNew(log.ToolDispatchData{CallID: "c2", Name: "send_mail", Effect: log.EffectExternalWrite}),
		log.Message.MustNew(schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockToolResult, ToolCallID: "c1"}}}),
	)
	all, _ := log.All(f.ctx, f.h)
	path, _ := log.Path(all, f.h.Leaf())
	in, err := log.Interrupted(path)
	if err != nil {
		t.Fatal(err)
	}
	if in.Turn != turn.ID || len(in.Pending) != 2 || in.Pending[0].CallID != "c2" || in.Pending[0].Dispatch == nil || in.Pending[1].Dispatch != nil {
		t.Fatalf("interruption %+v", in)
	}
	f.add(log.Closers(in, time.Now())...)
	all, _ = log.All(f.ctx, f.h)
	path, _ = log.Path(all, f.h.Leaf())
	if in, _ := log.Interrupted(path); in.Turn != "" || len(in.Pending) != 0 {
		t.Fatalf("after closers: %+v", in)
	}
}

func TestBuildViewIsAPureProjection(t *testing.T) {
	f := newFixture(t)
	es := f.add(logtest.Msg(schema.RoleUser, "q"), logtest.Msg(schema.RoleAssistant, "a"))
	f.add(log.ContextEdit.MustNew(log.ContextEditData{Target: es[1].ID, Omit: true}), logtest.Msg(schema.RoleUser, "q2"))
	all, _ := log.All(f.ctx, f.h)
	// the conversation as a projection: messages of the log, in order
	conv := log.Fold[[]string]{Step: func(v []string, e log.Entry) ([]string, error) {
		if !log.Message.Is(e) {
			return v, nil
		}
		m, err := log.Message.Decode(e)
		return append(slices.Clip(v), schema.Text(m.Content)), err
	}}
	logtest.Projection(t, conv, all, nil)
	if got, _ := log.Project(conv, all); !reflect.DeepEqual(got, []string{"q", "a", "q2"}) {
		t.Fatalf("projection %q", got)
	}
}
