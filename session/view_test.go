package session_test

import (
	"context"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/session"
	"github.com/threads3/threads3/session/sessiontest"
)

func ptr(s string) *string { return &s }

func texts(v session.View) []string {
	out := make([]string, len(v.Messages))
	for i, m := range v.Messages {
		out[i] = schema.Text(m.Content)
	}
	return out
}

type fixture struct {
	t   *testing.T
	ctx context.Context
	h   session.Handle
}

func newFixture(t *testing.T) *fixture {
	h, err := session.NewMemory().Create(context.Background(), session.Header{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })
	return &fixture{t: t, ctx: context.Background(), h: h}
}

func (f *fixture) add(es ...session.Entry) []session.Entry {
	f.t.Helper()
	out, err := f.h.Append(f.ctx, es...)
	if err != nil {
		f.t.Fatal(err)
	}
	return out
}

func (f *fixture) view() session.View {
	f.t.Helper()
	v, err := session.Load(f.ctx, f.h)
	if err != nil {
		f.t.Fatal(err)
	}
	return v
}

func TestViewMessagesAndSystem(t *testing.T) {
	f := newFixture(t)
	first := f.add(session.System.MustNew(session.SystemPatch{
		Sections:   []session.SectionPatch{{Name: "base", Text: ptr("You are helpful.")}, {Name: "cwd", Text: ptr("cwd: /a")}},
		ToolsAdded: []model.ToolDef{{Name: "read"}, {Name: "write"}},
	}))[0]
	f.add(session.Model.MustNew(session.ModelChange{Model: "m1"}),
		sessiontest.Msg(schema.RoleUser, "q"),
		session.Injected.MustNew(session.InjectedMessage{Source: "skill", Message: schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "skill text"}}}}),
		session.System.MustNew(session.SystemPatch{
			Sections:     []session.SectionPatch{{Name: "cwd", Text: nil}, {Name: "skills", Text: ptr("skills: x")}, {Name: "base", Text: ptr("Be brief.")}},
			ToolsRemoved: []string{"write"},
			ToolsAdded:   []model.ToolDef{{Name: "read", Description: "v2"}},
		}),
		session.Label.MustNew(session.LabelData{Target: first.ID, Label: "start"}),
		session.Model.MustNew(session.ModelChange{Model: "m2"}),
		sessiontest.Msg(schema.RoleAssistant, "a"),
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
	es := f.add(session.System.MustNew(session.SystemPatch{Sections: []session.SectionPatch{{Name: "base", Text: ptr("old prompt")}}}),
		sessiontest.Msg(schema.RoleUser, "q1"), sessiontest.Msg(schema.RoleAssistant, "a1"),
		sessiontest.Msg(schema.RoleUser, "q2"), sessiontest.Msg(schema.RoleAssistant, "a2"))
	f.add(session.Compaction.MustNew(session.CompactionData{Summary: "talked about 1", FirstKept: es[3].ID}))
	f.add(sessiontest.Msg(schema.RoleUser, "q3"))
	v := f.view()
	if got := texts(v); !reflect.DeepEqual(got, []string{"talked about 1", "q2", "a2", "q3"}) {
		t.Fatalf("messages %q", got)
	}
	if v.Messages[0].Content[0].Source != session.SourceSummary || v.System.Prompt() != "old prompt" {
		t.Fatalf("summary %+v prompt %q", v.Messages[0], v.System.Prompt())
	}

	// a later compaction with a complete system state and nothing kept
	f.add(session.Compaction.MustNew(session.CompactionData{Summary: "all of it", System: &session.SystemState{Sections: []session.Section{{Name: "base", Text: "new prompt"}}}}))
	f.add(sessiontest.Msg(schema.RoleUser, "q4"))
	v = f.view()
	if got := texts(v); !reflect.DeepEqual(got, []string{"all of it", "q4"}) || v.System.Prompt() != "new prompt" {
		t.Fatalf("messages %q prompt %q", got, v.System.Prompt())
	}
	// the log keeps everything
	if all, _ := session.All(f.ctx, f.h); len(all) != 9 {
		t.Fatalf("log has %d entries", len(all))
	}
}

func TestViewContextEditsAreBranchRelative(t *testing.T) {
	f := newFixture(t)
	es := f.add(sessiontest.Msg(schema.RoleUser, "q"), sessiontest.Msg(schema.RoleAssistant, "long tool output"))
	edit := f.add(session.ContextEdit.MustNew(session.ContextEditData{Target: es[1].ID, Content: []schema.Block{{Type: schema.BlockText, Text: "[cleared]"}}}))[0]
	f.add(session.ContextEdit.MustNew(session.ContextEditData{Target: es[0].ID, Omit: true}))
	if got := texts(f.view()); !reflect.DeepEqual(got, []string{"[cleared]"}) {
		t.Fatalf("edited %q", got)
	}
	// a branch from before the edits sees the original entries
	if err := f.h.SetLeaf(es[1].ID); err != nil {
		t.Fatal(err)
	}
	f.add(session.BranchSummary.MustNew(session.BranchSummaryData{From: edit.ID, Summary: "tried clearing"}))
	if got := texts(f.view()); !reflect.DeepEqual(got, []string{"q", "long tool output", "tried clearing"}) {
		t.Fatalf("other branch %q", got)
	}
}

func TestViewCombinesMessagesLikeAddMessages(t *testing.T) {
	f := newFixture(t)
	result := func(id string) session.Entry {
		return session.Message.MustNew(schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockToolResult, ToolCallID: id}}})
	}
	f.add(session.Message.MustNew(schema.Message{ID: "u", Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "draft"}}}),
		session.Message.MustNew(schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{
			{Type: schema.BlockToolUse, ToolCallID: "c1"}, {Type: schema.BlockToolUse, ToolCallID: "c2"}, {Type: schema.BlockToolUse, ToolCallID: "c3"}}}),
		// results arrive as the calls finish, not in call order
		result("c3"), result("c1"), result("c2"),
		// a message with an existing id replaces it in place
		session.Message.MustNew(schema.Message{ID: "u", Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "final"}}}))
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
	turn := f.add(session.TurnStart.MustNew(session.TurnStartData{}))[0]
	f.add(sessiontest.Msg(schema.RoleUser, "go"),
		session.Message.MustNew(schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{
			{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "read"},
			{Type: schema.BlockToolUse, ToolCallID: "c2", ToolName: "send_mail"},
			{Type: schema.BlockToolUse, ToolCallID: "c3", ToolName: "grep"},
		}}),
		session.ToolDispatch.MustNew(session.ToolDispatchData{CallID: "c2", Name: "send_mail", Effect: session.EffectExternalWrite}),
		session.Message.MustNew(schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockToolResult, ToolCallID: "c1"}}}),
	)
	all, _ := session.All(f.ctx, f.h)
	path, _ := session.Path(all, f.h.Leaf())
	in, err := session.Interrupted(path)
	if err != nil {
		t.Fatal(err)
	}
	if in.Turn != turn.ID || len(in.Pending) != 2 || in.Pending[0].CallID != "c2" || in.Pending[0].Dispatch == nil || in.Pending[1].Dispatch != nil {
		t.Fatalf("interruption %+v", in)
	}
	f.add(session.Closers(in, time.Now())...)
	all, _ = session.All(f.ctx, f.h)
	path, _ = session.Path(all, f.h.Leaf())
	if in, _ := session.Interrupted(path); in.Turn != "" || len(in.Pending) != 0 {
		t.Fatalf("after closers: %+v", in)
	}
}

func TestBuildViewIsAPureProjection(t *testing.T) {
	f := newFixture(t)
	es := f.add(sessiontest.Msg(schema.RoleUser, "q"), sessiontest.Msg(schema.RoleAssistant, "a"))
	f.add(session.ContextEdit.MustNew(session.ContextEditData{Target: es[1].ID, Omit: true}), sessiontest.Msg(schema.RoleUser, "q2"))
	all, _ := session.All(f.ctx, f.h)
	// the conversation as a projection: messages of the log, in order
	conv := session.Fold[[]string]{Step: func(v []string, e session.Entry) ([]string, error) {
		if !session.Message.Is(e) {
			return v, nil
		}
		m, err := session.Message.Decode(e)
		return append(slices.Clip(v), schema.Text(m.Content)), err
	}}
	sessiontest.Projection(t, conv, all, nil)
	if got, _ := session.Project(conv, all); !reflect.DeepEqual(got, []string{"q", "a", "q2"}) {
		t.Fatalf("projection %q", got)
	}
}
