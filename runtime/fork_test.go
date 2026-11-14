package runtime_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

func userMsg(id string, blocks ...schema.Block) schema.Message {
	return schema.Message{ID: id, Role: schema.RoleUser, Content: blocks}
}

func txt(s string) schema.Block { return schema.Block{Type: schema.BlockText, Text: s} }

// craft stores a terminal (or other-status) run with the given messages.
func craft(t *testing.T, st store.Store, status string, ctxStart int64, msgs ...schema.Message) string {
	t.Helper()
	runID := "run-src-" + status
	err := st.Transact(context.Background(), func(tx store.Tx) error {
		if _, err := tx.Tasks().Ensure(context.Background(), "local", "task-src-"+status); err != nil {
			return err
		}
		run := store.RunRecord{Scope: "local", ID: runID, TaskID: "task-src-" + status, Status: status, Version: 1,
			Definition: autoDef(), ContextStartSeq: ctxStart, CreatedAt: time.Now(), UpdatedAt: time.Now()}
		if err := tx.Runs().Create(context.Background(), &run); err != nil {
			return err
		}
		for i, m := range msgs {
			if err := tx.Messages().Append(context.Background(), &store.MessageRecord{RunID: runID, Seq: int64(i + 1), Message: m}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return runID
}

func history() []schema.Message {
	return []schema.Message{
		userMsg("u1", txt("q1")),                      // 1
		*toolMsg("c1", "echo", json.RawMessage(`{}`)), // 2
		userMsg("r1", schema.Block{Type: schema.BlockToolResult, ToolCallID: "c1", Content: []schema.Block{txt("ok")}}), // 3
		*textMsg("a1"),           // 4
		userMsg("u2", txt("q2")), // 5
		*textMsg("a2"),           // 6
		userMsg("u3", schema.Block{Type: schema.BlockImage, MediaType: "image/png", Data: []byte("AAAA")}), // 7 image only
		*textMsg("a3"), // 8
	}
}

func textsOf(v runtime.RunView) []string {
	var out []string
	for _, m := range v.Messages {
		var b strings.Builder
		for _, bl := range m.Message.Content {
			switch bl.Type {
			case schema.BlockText:
				b.WriteString(bl.Text)
			case schema.BlockToolUse:
				b.WriteString("<use " + bl.ToolCallID + ">")
			case schema.BlockToolResult:
				b.WriteString("<result " + bl.ToolCallID + ">")
			case schema.BlockImage:
				b.WriteString("<image>")
			}
		}
		out = append(out, string(m.Message.Role)+":"+b.String())
	}
	return out
}

func TestForkCopiesTheExactPrefixAndContinues(t *testing.T) {
	st := testStore(t)
	src := craft(t, st, store.RunSucceeded, 0, history()...)
	e := newEngine(t, st, fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("forked-answer")}, {Message: textMsg("later-answer")}}}), regWith(t))
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef(), Input: runtime.TextInput("EDITED"), Fork: &runtime.ForkFrom{RunID: src, BeforeSeq: 5}})
	if err != nil {
		t.Fatal(err)
	}
	if ref.TaskID == "task-src-succeeded" {
		t.Fatal("a fork must start a new task")
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	want := []string{"user:q1", "assistant:<use c1>", "user:<result c1>", "assistant:a1", "user:EDITED", "assistant:forked-answer"}
	got := textsOf(v)
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("history:\n%v\nwant\n%v", got, want)
	}
	assertProtocolValid(t, viewMessages(v))
	if v.Record.PreviousRunID != "" {
		t.Fatalf("a fork has no previous run: %s", v.Record.PreviousRunID)
	}
	// the source is untouched
	sv, _ := e.Get(context.Background(), src)
	if len(sv.Messages) != 8 {
		t.Fatalf("source changed: %d messages", len(sv.Messages))
	}
	// the forked task continues normally on a later submit
	ref2, err := e.Submit(context.Background(), runtime.SubmitRequest{TaskID: ref.TaskID, Definition: autoDef(), Input: runtime.TextInput("next")})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref2.RunID, store.RunSucceeded)
	v2, _ := e.Get(context.Background(), ref2.RunID)
	got2 := textsOf(v2)
	if len(got2) != 8 || got2[4] != "user:EDITED" || got2[6] != "user:next" || got2[7] != "assistant:later-answer" {
		t.Fatalf("continuation: %v", got2)
	}
	// forking from the image-only user message (seq 7) is allowed
	e2 := newEngine(t, st, fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("x")}}}), regWith(t))
	if _, err := e2.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef(), Input: runtime.TextInput("again"), Fork: &runtime.ForkFrom{RunID: src, BeforeSeq: 7}}); err != nil {
		t.Fatalf("fork before an image message: %v", err)
	}
}

func TestForkAtTheFirstMessageStartsEmpty(t *testing.T) {
	st := testStore(t)
	src := craft(t, st, store.RunSucceeded, 0, history()...)
	e := newEngine(t, st, fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("fresh")}}}), regWith(t))
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef(), Input: runtime.TextInput("brand new"), Fork: &runtime.ForkFrom{RunID: src, BeforeSeq: 1}})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	if got := textsOf(v); strings.Join(got, "|") != "user:brand new|assistant:fresh" {
		t.Fatalf("history: %v", got)
	}
}

func TestForkClosesUncoveredToolUse(t *testing.T) {
	st := testStore(t)
	src := craft(t, st, store.RunFailed, 0,
		userMsg("u1", txt("q1")),
		*toolMsg("c9", "slow", json.RawMessage(`{}`)), // never answered
		userMsg("u2", txt("retry")),
		*textMsg("a2"))
	e := newEngine(t, st, fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("ok")}}}), regWith(t))
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef(), Input: runtime.TextInput("edited retry"), Fork: &runtime.ForkFrom{RunID: src, BeforeSeq: 3}})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	msgs := viewMessages(v)
	assertProtocolValid(t, msgs)
	var synth bool
	for _, m := range msgs {
		for _, b := range m.Content {
			if b.Type == schema.BlockToolResult && b.ToolCallID == "c9" && strings.Contains(firstText(b.Content), "interrupted") {
				synth = true
			}
		}
	}
	if !synth {
		t.Fatalf("no synthetic tool_result: %v", textsOf(v))
	}
	last := msgs[len(msgs)-2]
	if last.Role != schema.RoleUser || !strings.Contains(firstText(append([]schema.Block(nil), last.Content[len(last.Content)-1:]...)), "edited retry") {
		t.Fatalf("the edit must follow the closing results in one user message: %v", textsOf(v))
	}
}

func TestForkValidation(t *testing.T) {
	st := testStore(t)
	src := craft(t, st, store.RunSucceeded, 0, history()...)
	compacted := craft(t, st, store.RunCancelled, 5, history()...)
	e := newEngine(t, st, fake.New(fake.Config{}), regWith(t))
	// crafted after the engine started, so crash recovery does not adopt it
	running := craft(t, st, store.RunRunning, 0, history()...)
	try := func(ctx context.Context, run string, seq int64, def ...string) error {
		_, err := e.Submit(ctx, runtime.SubmitRequest{Definition: autoDef(), Input: runtime.TextInput("x"), Fork: &runtime.ForkFrom{RunID: run, BeforeSeq: seq}})
		return err
	}
	bg := context.Background()
	for name, c := range map[string]struct {
		run  string
		seq  int64
		code schema.Code
		msg  string
	}{
		"assistant message":         {src, 4, schema.CodeInvalidInput, "not a user message"},
		"tool_result-only message":  {src, 3, schema.CodeInvalidInput, "not a user message"},
		"past the end":              {src, 99, schema.CodeInvalidInput, "no message"},
		"zero":                      {src, 0, schema.CodeInvalidInput, "no message"},
		"before the active context": {compacted, 5, schema.CodeInvalidInput, "the context was compacted here"},
		"inside the compacted part": {compacted, 1, schema.CodeInvalidInput, "the context was compacted here"},
		"non-terminal source":       {running, 5, schema.CodeStateConflict, "still active"},
		"unknown source":            {"run-nope", 5, schema.CodeNotFound, ""},
	} {
		err := try(bg, c.run, c.seq)
		if schema.CodeOf(err) != c.code || (c.msg != "" && !strings.Contains(err.Error(), c.msg)) {
			t.Errorf("%s: %v (want %s %q)", name, err, c.code, c.msg)
		}
	}
	// after the compaction point the fork works, from the active context
	if err := try(bg, compacted, 7); err != nil {
		t.Errorf("fork inside the active context: %v", err)
	}
	// scope isolation: another scope cannot fork from this run
	if err := try(runtime.WithScope(bg, "other"), src, 5); schema.CodeOf(err) != schema.CodeNotFound {
		t.Errorf("foreign scope: %v", err)
	}
	// a fork cannot continue a task
	_, err := e.Submit(bg, runtime.SubmitRequest{TaskID: "task-src-succeeded", Definition: autoDef(), Input: runtime.TextInput("x"), Fork: &runtime.ForkFrom{RunID: src, BeforeSeq: 5}})
	if schema.CodeOf(err) != schema.CodeInvalidInput {
		t.Errorf("fork with a task id: %v", err)
	}
}

func TestPlanModeOffersOnlyReadOnlyToolsAndDeniesTheRest(t *testing.T) {
	st := testStore(t)
	wrote := false
	reg := regWith(t,
		funcTool("peek", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("seen", false), nil
		}),
		funcTool("scribble", tool.EffectWorkspaceWrite, func(ctx context.Context, c tool.Call) (tool.Result, error) {
			wrote = true
			return tool.TextResult("done", false), nil
		}))
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "scribble", json.RawMessage(`{}`))},
		{Message: textMsg("plan written")}}})
	e := newEngine(t, st, fm, reg)
	def := autoDef("peek", "scribble")
	def.Policy.Mode = policy.ModePlan
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("plan it")})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	if wrote {
		t.Fatal("plan mode executed a write tool")
	}
	reqs := fm.Requests()
	if len(reqs) == 0 || len(reqs[0].Tools) != 1 || reqs[0].Tools[0].Name != "peek" {
		t.Fatalf("tools offered to the model: %+v", reqs[0].Tools)
	}
	v, _ := e.Get(context.Background(), ref.RunID)
	if len(v.Calls) != 1 || v.Calls[0].Status != store.CallDenied || !strings.Contains(callText(v, 0), "plan mode is read-only") {
		t.Fatalf("calls: %+v", v.Calls)
	}
}
