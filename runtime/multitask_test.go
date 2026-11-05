package runtime_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/model"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

func userTexts(v runtime.RunView) string {
	var b []string
	for _, m := range viewMessages(v) {
		if m.Role != schema.RoleUser {
			continue
		}
		for _, bl := range m.Content {
			if bl.Type == schema.BlockText {
				b = append(b, bl.Text)
			}
		}
	}
	return strings.Join(b, "|")
}

// Double texting (design 21 T1): what a second input does while the task's
// first run is still working.
func TestSubmitMultitaskStrategies(t *testing.T) {
	setup := func(t *testing.T, steps ...fake.Step) (*runtime.Engine, runtime.RunRef, chan struct{}) {
		started := make(chan struct{}, 4)
		release := make(chan struct{})
		block := funcTool("block", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
			started <- struct{}{}
			select {
			case <-release:
				return tool.Result{Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}, nil
			case <-ctx.Done():
				return tool.Result{}, ctx.Err()
			}
		})
		all := append([]fake.Step{{Message: toolMsg("c1", "block", []byte(`{}`))}}, steps...)
		e := newEngine(t, testStore(t), fake.New(fake.Config{Steps: all}), regWith(t, block))
		first, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef("block"), Input: runtime.TextInput("first")})
		if err != nil {
			t.Fatal(err)
		}
		<-started
		return e, first, release
	}
	second := func(task, strategy string) runtime.SubmitRequest {
		return runtime.SubmitRequest{TaskID: task, Definition: autoDef("block"), Input: runtime.TextInput("second"), Multitask: strategy}
	}

	t.Run("reject (default)", func(t *testing.T) {
		e, first, _ := setup(t)
		for _, s := range []string{"", runtime.MultitaskReject} {
			if _, err := e.Submit(context.Background(), second(first.TaskID, s)); schema.CodeOf(err) != schema.CodeTaskBusy {
				t.Fatalf("%q: err = %v, want task_busy", s, err)
			}
		}
		if _, err := e.Submit(context.Background(), second(first.TaskID, "nope")); schema.CodeOf(err) != schema.CodeInvalidInput {
			t.Fatalf("unknown strategy: %v", err)
		}
	})
	t.Run("interrupt keeps the first input", func(t *testing.T) {
		e, first, _ := setup(t, fake.Step{Message: textMsg("answer-2")})
		ref, err := e.Submit(context.Background(), second(first.TaskID, runtime.MultitaskInterrupt))
		if err != nil {
			t.Fatal(err)
		}
		mustTerminal(t, e, first.RunID, store.RunCancelled)
		mustTerminal(t, e, ref.RunID, store.RunSucceeded)
		v, _ := e.Get(context.Background(), ref.RunID)
		if got := userTexts(v); !strings.Contains(got, "first") || !strings.Contains(got, "second") {
			t.Fatalf("interrupt context: %q", got)
		}
		assertProtocolValid(t, viewMessages(v))
	})
	t.Run("rollback drops the interrupted run", func(t *testing.T) {
		e, first, _ := setup(t, fake.Step{Message: textMsg("answer-2")})
		ref, err := e.Submit(context.Background(), second(first.TaskID, runtime.MultitaskRollback))
		if err != nil {
			t.Fatal(err)
		}
		mustTerminal(t, e, ref.RunID, store.RunSucceeded)
		v, _ := e.Get(context.Background(), ref.RunID)
		if got := userTexts(v); strings.Contains(got, "first") || !strings.Contains(got, "second") || ref.TaskID != first.TaskID {
			t.Fatalf("rollback context: %q (task %s)", got, ref.TaskID)
		}
		// a retry of the same request answers with the same run, never cancels it
		req := second(first.TaskID, runtime.MultitaskRollback)
		req.RequestID = "r-roll"
		e2, f2, _ := setup(t, fake.Step{Message: textMsg("x")})
		req.TaskID = f2.TaskID
		r1, err := e2.Submit(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		r2, err := e2.Submit(context.Background(), req)
		if err != nil || r1 != r2 {
			t.Fatalf("retry: %+v %+v %v", r1, r2, err)
		}
		mustTerminal(t, e2, r1.RunID, store.RunSucceeded)
	})
	t.Run("enqueue runs after the active run", func(t *testing.T) {
		e, first, release := setup(t, fake.Step{Message: textMsg("answer-1")}, fake.Step{Message: textMsg("answer-2")})
		ref, err := e.Submit(context.Background(), second(first.TaskID, runtime.MultitaskEnqueue))
		if err != nil {
			t.Fatal(err)
		}
		if v, _ := e.Get(context.Background(), first.RunID); store.TerminalRun(v.Record.Status) {
			t.Fatal("enqueue must not stop the active run")
		}
		close(release) // the first run finishes; the queued input starts the next
		mustTerminal(t, e, first.RunID, store.RunSucceeded)
		waitFor(t, "queued input runs", func() bool {
			r, ok, _ := e.LatestRunOfTask(context.Background(), first.TaskID)
			return ok && r.ID != first.RunID && r.Status == store.RunSucceeded
		})
		_ = ref
	})
}

// Fork with edits (design 21 T1): the copied history is changed — a tool
// result and a user message — and the source run stays as it was.
func TestForkWithEdits(t *testing.T) {
	echo := funcTool("echo", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		return tool.Result{Content: []schema.Block{{Type: schema.BlockText, Text: "ORIGINAL"}}}, nil
	})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "echo", []byte(`{}`))}, {Message: textMsg("a1")}, // run 1
		{Message: textMsg("a2")}, // run 2
		{Message: textMsg("a3")}, // fork
	}})
	e := newEngine(t, testStore(t), fm, regWith(t, echo))
	ctx := context.Background()
	r1, _ := e.Submit(ctx, runtime.SubmitRequest{Definition: autoDef("echo"), Input: runtime.TextInput("q1")})
	mustTerminal(t, e, r1.RunID, store.RunSucceeded)
	r2, _ := e.Submit(ctx, runtime.SubmitRequest{TaskID: r1.TaskID, Definition: autoDef("echo"), Input: runtime.TextInput("q2")})
	mustTerminal(t, e, r2.RunID, store.RunSucceeded)
	v2, _ := e.Get(ctx, r2.RunID)
	var q1Seq, q2Seq, resultSeq int64
	for _, m := range v2.Messages {
		for _, b := range m.Message.Content {
			switch {
			case b.Type == schema.BlockText && b.Text == "q1":
				q1Seq = m.Seq
			case b.Type == schema.BlockText && b.Text == "q2":
				q2Seq = m.Seq
			case b.Type == schema.BlockToolResult:
				resultSeq = m.Seq
			}
		}
	}
	if q2Seq == 0 || resultSeq == 0 {
		t.Fatalf("seqs: q1 %d q2 %d result %d", q1Seq, q2Seq, resultSeq)
	}
	hist, err := e.History(ctx, r2.RunID)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, p := range hist {
		got = append(got, fmt.Sprintf("%s:%d:%s:%s:%s:%v", p.Kind, p.Seq, p.CallID, p.Tool, p.Summary, p.Forkable))
	}
	want := []string{
		fmt.Sprintf("user:%d:::q1:true", q1Seq),
		fmt.Sprintf("tool_result:%d:c1:echo:ORIGINAL:true", resultSeq),
		fmt.Sprintf("user:%d:::q2:true", q2Seq),
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("history:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if _, err := e.History(runtime.WithScope(ctx, "other"), r2.RunID); schema.CodeOf(err) != schema.CodeNotFound {
		t.Fatalf("foreign scope history: %v", err)
	}
	bad := []runtime.ForkEdit{{Seq: resultSeq, Text: "x"}}
	if _, err := e.Submit(ctx, runtime.SubmitRequest{Definition: autoDef("echo"), Input: runtime.TextInput("q3"),
		Fork: &runtime.ForkFrom{RunID: r2.RunID, BeforeSeq: q2Seq, Edits: bad}}); schema.CodeOf(err) != schema.CodeInvalidInput {
		t.Fatalf("editing a tool-result message without call_id: %v", err)
	}
	edits := []runtime.ForkEdit{{Seq: resultSeq, CallID: "c1", Text: "EDITED"}, {Seq: q1Seq, Text: "q1-edited"}}
	f, err := e.Submit(ctx, runtime.SubmitRequest{Definition: autoDef("echo"), Input: runtime.TextInput("q3"),
		Fork: &runtime.ForkFrom{RunID: r2.RunID, BeforeSeq: q2Seq, Edits: edits}})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, f.RunID, store.RunSucceeded)
	dump := func(v runtime.RunView) string {
		var b strings.Builder
		for _, m := range viewMessages(v) {
			for _, bl := range m.Content {
				b.WriteString(bl.Text + "|")
				for _, c := range bl.Content {
					b.WriteString(c.Text + "|")
				}
			}
		}
		return b.String()
	}
	fv, _ := e.Get(ctx, f.RunID)
	if got := dump(fv); !strings.Contains(got, "EDITED") || strings.Contains(got, "ORIGINAL") || !strings.Contains(got, "q1-edited") || strings.Contains(got, "q2") {
		t.Fatalf("fork history: %s", got)
	}
	assertProtocolValid(t, viewMessages(fv))
	if got := dump(v2); !strings.Contains(got, "ORIGINAL") || strings.Contains(got, "EDITED") {
		t.Fatalf("the source run changed: %s", got)
	}
}

// Custom progress events (design 21 T5): live to watchers, rate-limited,
// never persisted.
func TestToolCustomEvents(t *testing.T) {
	go1 := make(chan struct{})
	prog := funcTool("prog", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		<-go1
		for i := 0; i < 200; i++ {
			c.Custom("step", map[string]int{"i": i})
		}
		c.Custom("", 1) // no name: dropped
		return tool.Result{Content: []schema.Block{{Type: schema.BlockText, Text: "ok"}}}, nil
	})
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: toolMsg("c1", "prog", []byte(`{}`))}, {Message: textMsg("done")}}})
	e := newEngine(t, testStore(t), fm, regWith(t, prog))
	ctx := context.Background()
	ref, _ := e.Submit(ctx, runtime.SubmitRequest{Definition: autoDef("prog"), Input: runtime.TextInput("go")})
	ch, err := e.Watch(ctx, ref.RunID, 0)
	if err != nil {
		t.Fatal(err)
	}
	close(go1)
	n := 0
	for ev := range ch {
		if ev.Type == schema.EventCustom {
			if !ev.Provisional || !strings.Contains(string(ev.Data), `"name":"step"`) || !strings.Contains(string(ev.Data), `"call_id":"c1"`) {
				t.Fatalf("custom event: %+v", ev)
			}
			n++
		}
		if ev.Type == schema.EventRunFinished {
			break
		}
	}
	// 20 per second: a loop crossing a window boundary under load may pass
	// a few more, but most of 200 back-to-back events must be dropped
	if n < 20 || n >= 100 {
		t.Fatalf("custom events = %d, want ≥20 and well under 200 (rate limit)", n)
	}
	evs, _ := e.ReadEvents(ctx, ref.RunID, 0, 500)
	for _, ev := range evs {
		if ev.Type == schema.EventCustom {
			t.Fatal("a custom event was persisted")
		}
	}
}

// Structured output strategies (design 21 T6): a valid JSON text reply is
// the answer (no nudge turn); a model that constrains replies natively gets
// a response format and no synthetic tool.
func jsonEq(a json.RawMessage, b string) bool {
	var x, y any
	return json.Unmarshal(a, &x) == nil && json.Unmarshal([]byte(b), &y) == nil && fmt.Sprint(x) == fmt.Sprint(y)
}

func TestStructuredOutputStrategies(t *testing.T) {
	out := &agent.OutputSpec{Name: "final_answer", Schema: json.RawMessage(`{"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]}`)}
	def := autoDef()
	def.Output = out
	t.Run("json text reply accepted", func(t *testing.T) {
		fm := fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("```json\n{\"n\": 3}\n```")}}})
		e := newEngine(t, testStore(t), fm, regWith(t))
		ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("go")})
		rec := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
		if !jsonEq(rec.Output, `{"n":3}`) || len(fm.Requests()) != 1 {
			t.Fatalf("output %s, requests %d", rec.Output, len(fm.Requests()))
		}
	})
	t.Run("invalid json still nudged", func(t *testing.T) {
		fm := fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg(`{"n":"x"}`)}, {Message: toolMsg("f1", "final_answer", []byte(`{"n":1}`))}}})
		e := newEngine(t, testStore(t), fm, regWith(t))
		ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("go")})
		rec := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
		if !jsonEq(rec.Output, `{"n":1}`) || len(fm.Requests()) != 2 {
			t.Fatalf("output %s, requests %d", rec.Output, len(fm.Requests()))
		}
	})
	t.Run("native response format", func(t *testing.T) {
		fm := fake.New(fake.Config{Capabilities: model.Capabilities{Tools: true, StructuredOutput: true}, Steps: []fake.Step{{Message: textMsg(`{"n":7}`)}}})
		e := newEngine(t, testStore(t), fm, regWith(t))
		ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("go")})
		rec := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
		req := fm.Requests()[0]
		if req.ResponseFormat == nil || req.ResponseFormat.Name != "final_answer" || len(req.Tools) != 0 || !jsonEq(rec.Output, `{"n":7}`) {
			t.Fatalf("request %+v tools %d output %s", req.ResponseFormat, len(req.Tools), rec.Output)
		}
	})
}

// Model profiles (design 21 T6): matching profiles change the request only.
func TestModelProfiles(t *testing.T) {
	echo := funcTool("echo", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		return tool.Result{Content: []schema.Block{{Type: schema.BlockText, Text: "x"}}}, nil
	})
	fm := fake.New(fake.Config{Info: model.Info{Provider: "acme", Model: "tiny-1"}, Steps: []fake.Step{{Message: textMsg("ok")}}})
	e, err := runtime.New(context.Background(), runtime.Config{Store: testStore(t), DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fm}, Tools: regWith(t, echo), Workdir: t.TempDir(), Retry: fastRetry(),
		ModelProfiles: []runtime.ModelProfile{
			{Match: "acme/tiny-*", SystemAppend: "Keep answers short.", ToolDescriptions: map[string]string{"echo": "Repeat input."}},
			{Match: "other/*", SystemAppend: "NEVER"},
		}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef("echo"), Input: runtime.TextInput("go")})
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	req := fm.Requests()[0]
	if !strings.HasSuffix(req.System, "Keep answers short.") || strings.Contains(req.System, "NEVER") {
		t.Fatalf("system: %q", req.System)
	}
	for _, d := range req.Tools {
		if d.Name == "echo" && d.Description != "Repeat input." {
			t.Fatalf("tool description: %q", d.Description)
		}
	}
}
