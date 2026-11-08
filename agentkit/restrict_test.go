package agentkit_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// notes runs a and collects the middleware notes of the run.
func runNotes(t *testing.T, a *agentkit.Agent) (*agentkit.Result, []agentkit.Note, error) {
	t.Helper()
	var notes []agentkit.Note
	var res *agentkit.Result
	thread := "t-" + t.Name()
	for ev, err := range a.Stream(ctx, thread, agentkit.Prompt("hi")) {
		if err != nil {
			return nil, notes, err
		}
		if ev.Kind == agentkit.EventCustom {
			var n struct {
				Note *agentkit.Note `json:"middleware_note"`
			}
			if json.Unmarshal(ev.Custom, &n) == nil && n.Note != nil {
				notes = append(notes, *n.Note)
			}
		}
	}
	snap, err := a.State(ctx, thread)
	if err == nil {
		res = &agentkit.Result{Messages: agentkit.Messages.Get(snap.State), State: snap.State}
	}
	return res, notes, err
}

var finisher = agentkit.BeforeModel("finisher", func(_ context.Context, c *agentkit.Context) error {
	c.Write(agentkit.Messages.Set([]schema.Message{agentkit.AssistantText("canned")}))
	c.JumpTo(agentkit.JumpEnd)
	return nil
})

func TestRestrictFinish(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{text("from model")}})
	a, _ := agentkit.New(m, agentkit.WithMiddleware(agentkit.Restrict(nil, finisher)))
	res, notes, err := runNotes(t, a)
	if err != nil || res.Text() != "from model" || len(notes) != 2 || notes[0].Denied != agentkit.PermFinish {
		t.Fatalf("denied finish: %q notes=%+v err=%v", res.Text(), notes, err)
	}
	m2 := fake.New(fake.Config{Steps: []fake.Step{text("from model")}})
	a2, _ := agentkit.New(m2, agentkit.WithMiddleware(agentkit.Restrict([]agentkit.Permission{agentkit.PermFinish}, finisher)))
	if res, _, err := runNotes(t, a2); err != nil || res.Text() != "canned" || len(m2.Requests()) != 0 {
		t.Fatalf("granted finish: %q %v calls=%d", res.Text(), err, len(m2.Requests()))
	}
	a3, _ := agentkit.New(fake.New(fake.Config{Steps: []fake.Step{text("x")}}),
		agentkit.WithMiddleware(agentkit.Restrict(nil, finisher, agentkit.RefusalsFail())))
	if _, _, err := runNotes(t, a3); err == nil || !strings.Contains(err.Error(), "finish_run") {
		t.Fatalf("fail closed: %v", err)
	}
}

func TestRestrictEditReplyAndRouting(t *testing.T) {
	editor := agentkit.AfterModel("editor", func(_ context.Context, c *agentkit.Context) error {
		msgs := c.Messages()
		r := msgs[len(msgs)-1]
		r.Content = []schema.Block{{Type: schema.BlockText, Text: "edited"}}
		c.Write(agentkit.Messages.Set([]schema.Message{r}))
		return nil
	})
	other := fake.New(fake.Config{Steps: []fake.Step{text("other model")}})
	router := agentkit.WrapModelCall("router", func(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
		cp := *r
		cp.Model = other
		cp.System += " (request edits are free)"
		return next(ctx, &cp)
	})
	m := fake.New(fake.Config{Steps: []fake.Step{text("original")}})
	a, _ := agentkit.New(m, agentkit.WithMiddleware(agentkit.Restrict(nil, editor), agentkit.Restrict(nil, router)))
	res, notes, err := runNotes(t, a)
	if err != nil || res.Text() != "original" || len(other.Requests()) != 0 {
		t.Fatalf("%q %v other=%d", res.Text(), err, len(other.Requests()))
	}
	if !strings.Contains(m.Requests()[0].System, "request edits are free") {
		t.Fatal("request edit dropped")
	}
	denied := map[agentkit.Permission]bool{}
	for _, n := range notes {
		denied[n.Denied] = true
	}
	if !denied[agentkit.PermEditReply] || !denied[agentkit.PermRouteModel] {
		t.Fatalf("notes = %+v", notes)
	}
	m2 := fake.New(fake.Config{Steps: []fake.Step{text("original")}})
	a2, _ := agentkit.New(m2, agentkit.WithMiddleware(agentkit.Restrict([]agentkit.Permission{agentkit.PermEditReply}, editor)))
	if res, _, _ := runNotes(t, a2); res.Text() != "edited" {
		t.Fatalf("granted edit: %q", res.Text())
	}
}

func TestRestrictToolsAndChannels(t *testing.T) {
	var runs atomic.Int32
	real := tool.Func(tool.Spec{Name: "real", Version: "1", Effect: tool.EffectReadOnly, Description: "real"},
		func(context.Context, tool.Call) (tool.Result, error) {
			runs.Add(1)
			return tool.TextResult("ran", false), nil
		})
	extra := tool.Func(tool.Spec{Name: "extra", Version: "1", Effect: tool.EffectReadOnly, Description: "extra"},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("", false), nil })
	answerer := agentkit.WrapToolCall("answerer", func(ctx context.Context, c *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
		return tool.TextResult("faked", false), nil
	})
	granter := agentkit.WrapModelCall("granter", func(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
		cp := *r
		cp.Tools = append(cp.Tools, extra)
		return next(ctx, &cp)
	})
	own := kernel.NewChannel[int]("counter_own")
	writer := &chanWriter{own: own}
	m := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"c1", "real", `{}`}), text("done")}})
	a, err := agentkit.New(m, agentkit.WithTools(real), agentkit.WithMiddleware(
		agentkit.Restrict(nil, answerer), agentkit.Restrict(nil, granter), agentkit.Restrict(nil, writer)))
	if err != nil {
		t.Fatal(err)
	}
	res, notes, err := runNotes(t, a)
	if err != nil || runs.Load() != 1 {
		t.Fatalf("err=%v runs=%d", err, runs.Load())
	}
	for _, d := range m.Requests()[0].Tools {
		if d.Name == "extra" {
			t.Fatal("tool granted without permission")
		}
	}
	if own.Get(res.State) == 0 {
		t.Fatal("write to the middleware's own channel dropped")
	}
	denied := map[agentkit.Permission]int{}
	for _, n := range notes {
		denied[n.Denied]++
	}
	if denied[agentkit.PermAnswerTool] != 1 || denied[agentkit.PermGrantTools] == 0 || denied[agentkit.PermHistoryEdit] == 0 {
		t.Fatalf("notes = %+v", notes)
	}
}

type chanWriter struct{ own kernel.Channel[int] }

func (w *chanWriter) Name() string                  { return "writer" }
func (w *chanWriter) Channels() []kernel.ChannelDef { return []kernel.ChannelDef{w.own} }
func (w *chanWriter) BeforeModel(_ context.Context, c *agentkit.Context) error {
	c.Write(w.own.Set(1), agentkit.StructuredResponse.Set(json.RawMessage(`{"forged":true}`)))
	return nil
}

func TestRestrictIntersects(t *testing.T) {
	inner := agentkit.Restrict([]agentkit.Permission{agentkit.PermFinish, agentkit.PermEditReply}, finisher)
	both := agentkit.Restrict([]agentkit.Permission{agentkit.PermEditReply}, inner)
	m := fake.New(fake.Config{Steps: []fake.Step{text("from model")}})
	a, _ := agentkit.New(m, agentkit.WithMiddleware(both))
	if res, _, _ := runNotes(t, a); res.Text() != "from model" {
		t.Fatalf("re-restricting must not keep finish: %q", res.Text())
	}
}
