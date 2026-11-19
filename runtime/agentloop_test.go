package runtime_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/agentkit/prebuilt"
	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// A tool-calling run ends the same way, and its messages
// and events land in the domain tables.
func TestAgentRunProjects(t *testing.T) {
	ran := 0
	reg := regWith(t, funcTool("look", tool.EffectReadOnly, func(context.Context, tool.Call) (tool.Result, error) {
		ran++
		return tool.TextResult("seen", false), nil
	}))
	m := fake.New(fake.Config{Steps: []fake.Step{{Message: toolMsg("c1", "look", json.RawMessage(`{}`))}, {Message: textMsg("done")}}})
	e, err := runtime.New(context.Background(), runtime.Config{Store: testStore(t), DefaultModel: "fake",
		Models: map[string]model.Model{"fake": m}, Tools: reg, Workdir: t.TempDir(), Retry: fastRetry()})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef("look"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	rec := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	if rec.Result != "done" || ran != 1 || len(viewMessages(v)) != 4 || rec.Turn != 2 {
		t.Fatalf("result=%q ran=%d messages=%d turn=%d", rec.Result, ran, len(viewMessages(v)), rec.Turn)
	}
	assertProtocolValid(t, viewMessages(v))
}

func agentkitEngine(t *testing.T, steps []fake.Step, tools ...tool.Tool) *runtime.Engine {
	t.Helper()
	e, err := runtime.New(context.Background(), runtime.Config{Store: testStore(t), DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fake.New(fake.Config{Steps: steps})}, Tools: regWith(t, tools...), Workdir: t.TempDir(), Retry: fastRetry()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	return e
}

// Approvals on the agentkit path use the engine's rows and Decide: the
// run parks waiting/approval with a pending call, and each verdict
// (approve, edit, reject with a reason) resumes the thread.
func TestAgentRunApprovals(t *testing.T) {
	for _, c := range []struct {
		name string
		d    runtime.Decision
		want string // tool input seen, or "" when it must not run
		res  string
	}{
		{"approve", runtime.Decision{Approve: true}, `{"p":"x"}`, ""},
		{"edit", runtime.Decision{Approve: true, Input: json.RawMessage(`{"p":"y"}`)}, `{"p":"y"}`, ""},
		{"reject", runtime.Decision{Message: "not today"}, "", "not today"},
	} {
		t.Run(c.name, func(t *testing.T) {
			var seen string
			danger := funcTool("danger", tool.EffectWorkspaceWrite, func(_ context.Context, call tool.Call) (tool.Result, error) {
				seen = string(call.Input)
				return tool.TextResult("did", false), nil
			})
			e := agentkitEngine(t, []fake.Step{{Message: toolMsg("c1", "danger", json.RawMessage(`{"p":"x"}`))}, {Message: textMsg("finished")}}, danger)
			ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: suggestDef("danger"), Input: runtime.TextInput("go")})
			if err != nil {
				t.Fatal(err)
			}
			v, err := e.Wait(waitCtx(t), ref.RunID)
			if err != nil || v.Record.WaitReason != store.WaitApproval || len(v.Pending) != 1 || seen != "" {
				t.Fatalf("parked: %+v pending=%d seen=%q %v", v.Record, len(v.Pending), seen, err)
			}
			d := c.d
			d.CallID, d.Actor = v.Pending[0].CallID, "tester"
			if err := e.Decide(context.Background(), d); err != nil {
				t.Fatal(err)
			}
			rec := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
			if rec.Result != "finished" || seen != c.want {
				t.Fatalf("result %q, tool saw %q", rec.Result, seen)
			}
			after, _ := e.Get(context.Background(), ref.RunID)
			msgs := viewMessages(after)
			assertProtocolValid(t, msgs)
			if c.res != "" && !strings.Contains(fmt.Sprint(msgs), c.res) {
				t.Fatalf("denial reason missing from the conversation")
			}
		})
	}
}

// A steer sent while a tool runs reaches the next model call on the
// agentkit path, once, and the input is marked applied.
func TestAgentRunSteer(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{})
	slow := funcTool("slow", tool.EffectReadOnly, func(context.Context, tool.Call) (tool.Result, error) {
		close(started)
		<-release
		return tool.TextResult("ok", false), nil
	})
	m := fake.New(fake.Config{Steps: []fake.Step{{Message: toolMsg("c1", "slow", json.RawMessage(`{}`))}, {Message: textMsg("done")}}})
	e, err := runtime.New(context.Background(), runtime.Config{Store: testStore(t), DefaultModel: "fake",
		Models: map[string]model.Model{"fake": m}, Tools: regWith(t, slow), Workdir: t.TempDir(), Retry: fastRetry()})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef("slow"), Input: runtime.TextInput("go")})
	<-started
	if err := e.Steer(context.Background(), runtime.SteerInput{RunID: ref.RunID, InputID: "s1", Content: runtime.TextInput("ALSO THIS")}); err != nil {
		t.Fatal(err)
	}
	close(release)
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	raw, _ := json.Marshal(m.Requests()[1].Messages)
	if strings.Count(string(raw), "ALSO THIS") != 1 {
		t.Fatalf("second request: %s", raw)
	}
	v, _ := e.Get(context.Background(), ref.RunID)
	if strings.Count(fmt.Sprint(viewMessages(v)), "ALSO THIS") != 1 {
		t.Fatal("steer not stored once")
	}
	assertProtocolValid(t, viewMessages(v))
}

// agentkit middleware given to the engine runs on every run, and its notes
// become middleware.applied events.
func TestEngineRunsAgentkitMiddleware(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("from model")}}})
	e, err := runtime.New(context.Background(), runtime.Config{Store: testStore(t), DefaultModel: "fake",
		Models: map[string]model.Model{"fake": m}, Tools: regWith(t), Workdir: t.TempDir(), Retry: fastRetry(),
		AgentMiddleware: []agentkit.Middleware{prebuilt.KeywordReply(prebuilt.ReplyRule{Pattern: "hours", Reply: "9-17"})},
		DefinitionAgentMiddleware: func(def agent.Definition) []agentkit.Middleware {
			return []agentkit.Middleware{prebuilt.ReplyRedact(prebuilt.RedactRule{Pattern: "model"})}
		}})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef(), Input: runtime.TextInput("opening hours?")})
	if rec := mustTerminal(t, e, ref.RunID, store.RunSucceeded); rec.Result != "9-17" || len(m.Requests()) != 0 {
		t.Fatalf("keyword reply: %q calls=%d", rec.Result, len(m.Requests()))
	}
	ref, _ = e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef(), Input: runtime.TextInput("anything")})
	if rec := mustTerminal(t, e, ref.RunID, store.RunSucceeded); rec.Result != "from ***" {
		t.Fatalf("redacted: %q", rec.Result)
	}
	evs, _ := e.ReadEvents(context.Background(), ref.RunID, 0, 500)
	noted := false
	for _, ev := range evs {
		noted = noted || (ev.Type == schema.EventMiddlewareApplied && strings.Contains(string(ev.Data), "reply_redact"))
	}
	if !noted {
		t.Fatal("agentkit note not recorded")
	}
	// DescribeChain answers what a run of the definition records
	info, ok := e.DescribeChain(autoDef())
	var recorded runtime.ChainInfo
	for _, ev := range evs {
		if ev.Type == schema.EventMiddlewareChain {
			_ = json.Unmarshal(ev.Data, &recorded)
		}
	}
	if !ok || info.Digest == "" || info.Digest != recorded.Digest || len(info.Entries) < 2 {
		t.Fatalf("describe %+v / recorded %+v", info, recorded)
	}
}

// counterMW counts its model calls in a channel: state of agentkit
// middleware carries over between the runs of a task.
type counterMW struct{ ch kernel.Channel[int] }

func (c counterMW) Name() string                  { return "counter" }
func (c counterMW) Channels() []kernel.ChannelDef { return []kernel.ChannelDef{c.ch} }
func (c counterMW) BeforeModel(_ context.Context, hc *agentkit.Context) error {
	hc.Write(c.ch.Set(c.ch.Get(hc.State) + 1))
	return nil
}

func TestAgentkitMiddlewareStateIsTaskLevel(t *testing.T) {
	ch := kernel.NewChannel[int]("test_counter")
	m := fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("one")}, {Message: textMsg("two")}}})
	sto := testStore(t)
	e, err := runtime.New(context.Background(), runtime.Config{Store: sto, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": m}, Tools: regWith(t), Workdir: t.TempDir(), Retry: fastRetry(),
		AgentMiddleware: []agentkit.Middleware{counterMW{ch}}})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	first, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef(), Input: runtime.TextInput("a")})
	mustTerminal(t, e, first.RunID, store.RunSucceeded)
	second, _ := e.Submit(context.Background(), runtime.SubmitRequest{TaskID: first.TaskID, Definition: autoDef(), Input: runtime.TextInput("b")})
	mustTerminal(t, e, second.RunID, store.RunSucceeded)
	var got int
	err = sto.Transact(context.Background(), func(tx store.Tx) error {
		rec, err := tx.Kernel().KVGet(context.Background(), "agent-task-state", "local/"+first.TaskID, "test_counter")
		if err == nil {
			got, _ = strconv.Atoi(string(rec.Value))
		}
		return err
	})
	if err != nil || got != 2 {
		t.Fatalf("task counter = %d (%v), want 2", got, err)
	}
}

// Graph model nodes run the definition's agentkit wrap_model_call hooks.
func TestGraphModelNodeRunsAgentkitWrappers(t *testing.T) {
	g := graph.New("g", "1").State("input", "").State("answer", "").Model("m", "say", "answer", nil).StartFrom("m").OutputKey("answer").Build()
	m := fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("secret model text")}}})
	e, err := runtime.New(context.Background(), runtime.Config{Store: testStore(t), DefaultModel: "fake",
		Models: map[string]model.Model{"fake": m}, Tools: regWith(t), Workdir: t.TempDir(), Retry: fastRetry(),
		Graphs:          map[string]graph.Graph{"g": g},
		AgentMiddleware: []agentkit.Middleware{prebuilt.ReplyRedact(prebuilt.RedactRule{Pattern: "secret"})}})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: agent.Definition{Name: "wf", Graph: "g"}, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	rec := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	if strings.Contains(rec.Result, "secret") || !strings.Contains(rec.Result, "***") {
		t.Fatalf("graph model reply not redacted: %q", rec.Result)
	}
}

// toolProviderMW offers its tools like deep's stack does.
type toolProviderMW []tool.Tool

func (toolProviderMW) Name() string         { return "provider" }
func (t toolProviderMW) Tools() []tool.Tool { return t }

// A side-effecting tool an agentkit middleware provides runs through the
// engine's dispatch: a crash mid-call ends in reconciliation, not a re-run.
func TestMiddlewareToolsGetDispatchRecordsAndReconciliation(t *testing.T) {
	var runs atomic.Int32
	started := make(chan struct{}, 1)
	exec := funcTool("deploy", tool.EffectExec, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		runs.Add(1)
		started <- struct{}{}
		<-ctx.Done()
		return tool.Result{}, ctx.Err()
	})
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: toolMsg("d1", "deploy", json.RawMessage(`{}`))}, {Message: textMsg("done")}}})
	st := testStore(t)
	cfg := runtime.Config{Store: st, DefaultModel: "fake", Models: map[string]model.Model{"fake": fm}, Tools: regWith(t),
		Workdir: t.TempDir(), Retry: fastRetry(), AgentMiddleware: []agentkit.Middleware{toolProviderMW{exec}}}
	e1, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	ref, _ := e1.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef(), Input: runtime.TextInput("ship it")})
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("deploy never started")
	}
	e1.Close()
	e2, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	v, err := e2.Wait(waitCtx(t), ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if v.Record.Status != store.RunWaiting || v.Record.WaitReason != store.WaitReconcile || runs.Load() != 1 {
		t.Fatalf("run %s/%s runs=%d calls=%+v", v.Record.Status, v.Record.WaitReason, runs.Load(), v.Calls)
	}
}
