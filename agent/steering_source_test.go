package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

func guidance(id, text string) schema.Message {
	return schema.Message{ID: id, Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: text}}}
}

func TestPollSteeringInActiveTurn(t *testing.T) {
	ctx := t.Context()
	var calls, polls atomic.Int32
	first := guidance("change", "use 130")
	first.Content[0].Taint = schema.TaintUntrusted
	second := guidance("scope", "keep the rest")
	lookup := tool.Func(tool.Spec{Name: "lookup", Idempotent: true, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) {
			calls.Add(1)
			return tool.TextResult("found", false), nil
		})
	source := agent.PollSteering("changes", func(_ context.Context, thread string) ([]schema.Message, error) {
		if thread != "report" {
			return nil, errors.New("wrong thread")
		}
		polls.Add(1)
		if calls.Load() == 0 {
			return nil, nil
		}
		// The reader can return the same durable rows for several steps.
		return []schema.Message{first, first, second}, nil
	})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		callStep("one", "lookup", "{}"), callStep("two", "lookup", "{}"), textStep("updated"),
	}})
	a, err := agent.New(agent.Config{Model: fm, Tools: []tool.Tool{lookup}, Middleware: []agent.Middleware{source}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "report", agent.Prompt("start"))
	if err != nil || res.Status != agent.StatusReady {
		t.Fatalf("result=%+v err=%v", res, err)
	}
	requests := fm.Requests()
	if len(requests) != 3 || len(requests[0].Messages) != 1 {
		t.Fatalf("requests=%+v", requests)
	}
	m := requests[1].Messages
	if len(m) != 5 || m[2].Content[0].Type != schema.BlockToolResult ||
		messageText(&m[3]) != "use 130" || m[3].Content[0].Taint != schema.TaintUntrusted ||
		messageText(&m[4]) != "keep the rest" {
		t.Fatalf("guidance must follow tool results in order: %+v", m)
	}
	if later := requests[2].Messages; len(later) != 7 || later[3].ID != m[3].ID || later[4].ID != m[4].ID {
		t.Fatalf("repeated rows changed the conversation: %+v", later)
	}
	if err := a.Steer(ctx, res.Thread, first); err != nil {
		t.Fatal(err)
	}
	if err := a.Steer(ctx, res.Thread, guidance(first.ID, "different")); !errors.Is(err, schema.CodeStateConflict) {
		t.Fatalf("changed key: %v", err)
	}
	if _, err := a.Continue(ctx, res.Thread); err != nil {
		t.Fatal(err)
	}
	if polls.Load() != 3 || calls.Load() != 2 || len(fm.Requests()) != 3 {
		t.Fatalf("replay invoked source, model or tool: %d/%d/%d", polls.Load(), len(fm.Requests()), calls.Load())
	}
	checkGuidanceReceipts(t, a, res.Thread, 2)
	path, err := a.Entries(ctx, res.Thread)
	if err != nil {
		t.Fatal(err)
	}
	if found, err := agent.SteeringRecorded(path, first); err != nil || !found {
		t.Fatalf("missing receipt: %v", err)
	}
	if found, err := agent.SteeringRecorded(path, guidance(first.ID, "different")); !errors.Is(err, schema.CodeStateConflict) || found {
		t.Fatalf("wrong payload matched: %v", err)
	}
	if found, err := agent.SteeringRecorded(path, guidance("new", "use 130")); err != nil || found {
		t.Fatalf("unrelated key matched: %v", err)
	}
}

func checkGuidanceReceipts(t *testing.T, a *agent.Agent, thread string, want int) {
	t.Helper()
	entries, err := a.Entries(t.Context(), thread)
	if err != nil {
		t.Fatal(err)
	}
	receipts := map[string]int{}
	for _, e := range entries {
		if e.Type == "agent.inbox" {
			receipts["inbox-"+e.ID] = 0
		}
		if log.Message.Is(e) {
			m, err := log.Message.Decode(e)
			if err != nil {
				t.Fatal(err)
			}
			if strings.HasPrefix(m.ID, "inbox-") {
				if _, ok := receipts[m.ID]; !ok {
					t.Fatalf("message has no receipt: %q", m.ID)
				}
				receipts[m.ID]++
			}
		}
	}
	if len(receipts) != want {
		t.Fatalf("receipts=%v, want %d", receipts, want)
	}
	for id, n := range receipts {
		if n != 1 {
			t.Fatalf("%s has %d copies", id, n)
		}
	}
}

func TestPollSteeringRetryAfterFailure(t *testing.T) {
	for _, failure := range []string{"reader", "model", "append"} {
		t.Run(failure, func(t *testing.T) {
			ctx := t.Context()
			base := log.NewMemory()
			var store log.Store = base
			if failure == "append" {
				// Version, input and max-turns commit before the first model batch.
				store = &injectStore{base: base, left: 3}
			}
			step := textStep("first")
			if failure == "model" {
				step = fake.Step{Err: schema.Errorf(schema.CodeRateLimited, "slow down")}
			}
			var polls atomic.Int32
			source := agent.PollSteering("changes", func(context.Context, string) ([]schema.Message, error) {
				if polls.Add(1) == 1 && failure == "reader" {
					return nil, errInjected
				}
				return []schema.Message{guidance("change", "use 130")}, nil
			})
			fm := fake.New(fake.Config{Steps: []fake.Step{step}})
			cfg := agent.Config{Model: fm, Store: store, SnapshotEvery: -1, Middleware: []agent.Middleware{source}}
			a, err := agent.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := a.Invoke(ctx, "report", agent.Prompt("start")); err == nil {
				t.Fatal("expected failure")
			}
			if got := len(fm.Requests()); (failure == "reader" && got != 0) || (failure != "reader" && got != 1) {
				t.Fatalf("unexpected provider calls: %d", got)
			}
			checkGuidanceReceipts(t, a, "report", 0)
			retry := fake.New(fake.Config{Steps: []fake.Step{textStep("updated")}})
			cfg.Model, cfg.Store = retry, base
			b, err := agent.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			res, err := b.Continue(ctx, "report")
			if err != nil || res.Status != agent.StatusReady || polls.Load() != 2 || len(retry.Requests()) != 1 {
				t.Fatalf("retry result=%+v err=%v polls=%d", res, err, polls.Load())
			}
			if m := retry.Requests()[0].Messages; len(m) != 2 || messageText(&m[1]) != "use 130" {
				t.Fatalf("retry lost guidance: %+v", m)
			}
			checkGuidanceReceipts(t, b, "report", 1)
		})
	}
}

func TestPollSteeringRejectsInvalidInputBeforeModel(t *testing.T) {
	for name, bad := range map[string][]schema.Message{
		"missing id":    {guidance("", "change")},
		"empty":         {{ID: "key"}},
		"assistant":     {{ID: "key", Role: schema.RoleAssistant, Content: guidance("key", "change").Content}},
		"forged result": {{ID: "key", Content: []schema.Block{{Type: schema.BlockToolResult}}}},
		"collision":     {guidance("key", "one"), guidance("key", "two")},
	} {
		t.Run(name, func(t *testing.T) {
			source := agent.PollSteering("changes", func(context.Context, string) ([]schema.Message, error) {
				return bad, nil
			})
			fm := fake.New(fake.Config{Steps: []fake.Step{textStep("unexpected")}})
			a, err := agent.New(agent.Config{Model: fm, Middleware: []agent.Middleware{source}})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := a.Invoke(t.Context(), "report", agent.Prompt("start")); !errors.Is(err, schema.CodeInvalidInput) || len(fm.Requests()) != 0 {
				t.Fatalf("err=%v, requests=%d", err, len(fm.Requests()))
			}
			checkGuidanceReceipts(t, a, "report", 0)
		})
	}
}

func TestPollSteeringAndDirectInputAnswerShareIDs(t *testing.T) {
	ctx := t.Context()
	fm := fake.New(fake.Config{Steps: []fake.Step{textStep("one"), textStep("two")}})
	m := guidance("change", "use 130")
	a, err := agent.New(agent.Config{Model: fm})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "report", agent.Prompt("start"))
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Steer(ctx, res.Thread, m); err != nil {
		t.Fatal(err)
	}
	path, err := a.Entries(ctx, res.Thread)
	if err != nil {
		t.Fatal(err)
	}
	if found, err := agent.SteeringRecorded(path, m); err != nil || !found {
		t.Fatalf("direct input answer: found=%v err=%v", found, err)
	}
	a, err = a.WithMiddleware(agent.PollSteering("changes", func(context.Context, string) ([]schema.Message, error) {
		return []schema.Message{m}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Continue(ctx, res.Thread); err != nil {
		t.Fatal(err)
	}
	requests := fm.Requests()
	if len(requests) != 2 || len(requests[1].Messages) != 3 || messageText(&requests[1].Messages[2]) != "use 130" {
		t.Fatalf("duplicate input: %+v", requests)
	}
	checkGuidanceReceipts(t, a, res.Thread, 0)
}
