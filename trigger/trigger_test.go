package trigger

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

func mustTime(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t
}

func TestCron(t *testing.T) {
	cases := []struct{ spec, tz, from, want string }{
		{"*/15 * * * *", "", "2026-01-01T10:07:30Z", "2026-01-01T10:15:00Z"},
		{"0 9 * * 1-5", "", "2026-10-23T09:00:00Z", "2026-10-26T09:00:00Z"}, // Fri 09:00 → Mon
		{"30 2 1 * *", "", "2026-02-15T00:00:00Z", "2026-03-01T02:30:00Z"},
		{"0 0 29 2 *", "", "2026-03-01T00:00:00Z", "2028-02-29T00:00:00Z"},  // leap day
		{"0 12 13 * 5", "", "2026-01-01T00:00:00Z", "2026-01-02T12:00:00Z"}, // dom OR dow (Fri)
		{"0 0 * * 7", "", "2026-10-23T00:00:00Z", "2026-10-25T00:00:00Z"},   // 7 = Sunday
		{"0 9 * * *", "Asia/Shanghai", "2026-10-23T02:00:00Z", "2026-10-24T01:00:00Z"},
		{"@every 1h", "", "2026-01-01T10:20:00Z", "2026-01-01T11:00:00Z"},
		{"@daily", "", "2026-01-01T10:20:00Z", "2026-01-02T00:00:00Z"},
	}
	for _, c := range cases {
		s, err := Parse(c.spec, c.tz)
		if err != nil {
			t.Fatalf("%s: %v", c.spec, err)
		}
		if got := s.Next(mustTime(c.from)); !got.Equal(mustTime(c.want)) {
			t.Fatalf("%s from %s: got %s want %s", c.spec, c.from, got.UTC().Format(time.RFC3339), c.want)
		}
	}
	for _, bad := range []string{"* * * *", "60 * * * *", "*/0 * * * *", "@every 10s", "a b c d e", "5-1 * * * *"} {
		if _, err := Parse(bad, ""); err == nil {
			t.Fatalf("%q accepted", bad)
		}
	}
	if _, err := Parse("0 * * * *", "Mars/Olympus"); err == nil {
		t.Fatal("bad tz accepted")
	}
}

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

type env struct {
	e      *runtime.Engine
	agents map[string]agent.Definition
	path   string
	clk    *clock
}

func newEnv(t *testing.T, mode policy.Mode, steps int) *env {
	t.Helper()
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	var fs []fake.Step
	for i := 0; i < steps; i++ {
		if mode == policy.ModeSuggest {
			fs = append(fs, fake.Step{Message: &schema.Message{ID: "t", Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
				Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c", ToolName: "danger", Input: json.RawMessage(`{}`)}}}})
		} else {
			fs = append(fs, fake.Step{Message: &schema.Message{ID: "m", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
				Content: []schema.Block{{Type: schema.BlockText, Text: "ok"}}}})
		}
	}
	reg := tool.NewRegistry()
	reg.Register(tool.Func(tool.Spec{Name: "danger", Version: "1", Effect: tool.EffectExternalWrite},
		func(ctx context.Context, c tool.Call) (tool.Result, error) { return tool.TextResult("x", false), nil }))
	e, err := runtime.New(context.Background(), runtime.Config{Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fake.New(fake.Config{Steps: fs})}, Tools: reg, Workdir: t.TempDir(),
		Retry: model.RetryConfig{MaxAttempts: 1, Sleep: func(context.Context, time.Duration) error { return nil }}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	return &env{e: e, path: filepath.Join(t.TempDir(), "triggers.json"),
		clk:    &clock{t: mustTime("2026-10-23T10:00:00Z")},
		agents: map[string]agent.Definition{"bot": {Name: "bot", Model: "fake", Tools: []string{"danger"}, Policy: policy.Config{Mode: mode}}}}
}

func (v *env) open(t *testing.T) *Manager {
	t.Helper()
	m, err := Open(v.path, v.e, v.agents, nil)
	if err != nil {
		t.Fatal(err)
	}
	m.now = v.clk.now
	return m
}

func runs(t *testing.T, e *runtime.Engine) []store.RunRecord {
	t.Helper()
	rs, err := e.ListRuns(runtime.WithScope(context.Background(), "local"), 100)
	if err != nil {
		t.Fatal(err)
	}
	return rs
}

// TestScheduleFiresOncePerSlot: each slot fires exactly once across
// ticks and restarts; downtime collapses to one catch-up run.
func TestScheduleFiresOncePerSlot(t *testing.T) {
	v := newEnv(t, policy.ModeFullAuto, 10)
	m := v.open(t)
	tr, _, err := m.Create(Trigger{Scope: "local", Name: "hourly", Kind: KindSchedule, Cron: "@every 1h", Agent: "bot", Prompt: "report"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	m.Tick(ctx)
	if n := len(runs(t, v.e)); n != 0 {
		t.Fatalf("fired before first slot: %d", n)
	}
	v.clk.add(65 * time.Minute) // 11:05 → slot 11:00
	m.Tick(ctx)
	m.Tick(ctx)
	if n := len(runs(t, v.e)); n != 1 {
		t.Fatalf("slot 11:00 fired %d times", n)
	}
	// Restart: a fresh manager from the persisted registry does not
	// re-fire the handled slot.
	m2 := v.open(t)
	m2.Tick(ctx)
	if n := len(runs(t, v.e)); n != 1 {
		t.Fatalf("restart re-fired: %d", n)
	}
	// Even a stale registry (crash before save) cannot double-start a
	// slot: the request id is deterministic per slot.
	m2.mu.Lock()
	cur := m2.trigs[tr.ID]
	cur.LastSlot = tr.CreatedAt
	m2.trigs[tr.ID] = cur
	m2.mu.Unlock()
	m2.Tick(ctx)
	if n := len(runs(t, v.e)); n != 1 {
		t.Fatalf("stale state double-fired: %d", n)
	}
	// Let the 11:00 run finish (overlap=skip would otherwise skip).
	wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if _, err := v.e.WaitTerminal(runtime.WithScope(wctx, "local"), m2.List("local")[0].LastRunID); err != nil {
		t.Fatal(err)
	}
	// Down for 5 hours: one catch-up run for the latest slot only.
	v.clk.add(5 * time.Hour) // 16:05
	m2.Tick(ctx)
	rs := runs(t, v.e)
	if len(rs) != 2 {
		t.Fatalf("catch-up fired %d runs total, want 2; state %+v", len(rs), m2.List("local")[0])
	}
	got := m2.List("local")[0]
	if !got.LastSlot.Equal(mustTime("2026-10-23T16:00:00Z")) || got.LastRunID == "" {
		t.Fatalf("state: %+v", got)
	}
	if next := m2.NextFire(got); !next.Equal(mustTime("2026-10-23T17:00:00Z")) {
		t.Fatalf("next fire %s", next)
	}
}

// TestScheduleOverlapSkip: while the previous run is still active
// (parked on an approval), the next slot is skipped and counted.
func TestScheduleOverlapSkip(t *testing.T) {
	v := newEnv(t, policy.ModeSuggest, 3)
	m := v.open(t)
	if _, _, err := m.Create(Trigger{Scope: "local", Name: "s", Kind: KindSchedule, Cron: "*/10 * * * *", Agent: "bot", Prompt: "p"}); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	v.clk.add(10 * time.Minute)
	m.Tick(ctx)
	first := m.List("local")[0].LastRunID
	wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if v2, err := v.e.Wait(runtime.WithScope(wctx, "local"), first); err != nil || v2.Record.Status != store.RunWaiting {
		t.Fatalf("first run not waiting: %v %v", v2.Record.Status, err)
	}
	v.clk.add(10 * time.Minute)
	m.Tick(ctx)
	got := m.List("local")[0]
	if got.Skipped != 1 || got.LastRunID != first || len(runs(t, v.e)) != 1 {
		t.Fatalf("overlap not skipped: %+v runs=%d", got, len(runs(t, v.e)))
	}
}

func TestWebhook(t *testing.T) {
	v := newEnv(t, policy.ModeFullAuto, 5)
	m := v.open(t)
	tr, tok, err := m.Create(Trigger{Scope: "local", Name: "ci", Kind: KindWebhook, Agent: "bot", Prompt: "Triage the CI failure."})
	if err != nil || !strings.HasPrefix(tok, "t3h_") {
		t.Fatalf("create: %v %q", err, tok)
	}
	ctx := context.Background()
	if _, err := m.Fire(ctx, tr.ID, "wrong", "d1", []byte(`{}`)); schema.CodeOf(err) != schema.CodeUnauthorized {
		t.Fatalf("bad token: %v", err)
	}
	if _, err := m.Fire(ctx, "trg_nope", tok, "d1", []byte(`{}`)); schema.CodeOf(err) != schema.CodeUnauthorized {
		t.Fatalf("unknown trigger must look like a bad token: %v", err)
	}
	r1, err := m.Fire(ctx, tr.ID, tok, "d1", []byte(`{"job":"build","status":"failed"}`))
	if err != nil {
		t.Fatal(err)
	}
	r2, _ := m.Fire(ctx, tr.ID, tok, "d1", []byte(`{"job":"build","status":"failed"}`))
	if r1.RunID != r2.RunID || len(runs(t, v.e)) != 1 {
		t.Fatal("redelivery started a second run")
	}
	view, _ := v.e.Get(runtime.WithScope(ctx, "local"), r1.RunID)
	in := view.Messages[0].Message.Content[0].Text
	if !strings.Contains(in, "untrusted data") || !strings.Contains(in, `"status":"failed"`) || !strings.Contains(in, "Triage the CI failure.") {
		t.Fatalf("input: %s", in)
	}
	// Validation.
	for _, bad := range []Trigger{
		{Scope: "local", Name: "x", Kind: KindSchedule, Cron: "nope", Agent: "bot", Prompt: "p"},
		{Scope: "local", Name: "x", Kind: KindSchedule, Cron: "@hourly", Agent: "ghost", Prompt: "p"},
		{Scope: "local", Name: "x", Kind: "email", Agent: "bot", Prompt: "p"},
	} {
		if _, _, err := m.Create(bad); err == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}
	if err := m.Delete("other", tr.ID); err == nil {
		t.Fatal("cross-scope delete")
	}
}

// TestConsolidateSchedule: a consolidate trigger runs memory consolidation
// for its agent on each slot — only when there are new sessions.
func TestConsolidateSchedule(t *testing.T) {
	v := newEnv(t, policy.ModeFullAuto, 10)
	m := v.open(t)
	if _, _, err := m.Create(Trigger{Scope: "local", Name: "nightly", Kind: KindConsolidate, Cron: "@daily", Agent: "nobody"}); err == nil {
		t.Fatal("unknown agent accepted")
	}
	tr, _, err := m.Create(Trigger{Scope: "local", Name: "nightly", Kind: KindConsolidate, Cron: "@daily", Agent: "bot"})
	if err != nil || tr.Prompt != "" {
		t.Fatalf("create: %+v %v", tr, err)
	}
	ctx := runtime.WithScope(context.Background(), "local")
	wait := func(id string) {
		wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if v2, err := v.e.WaitTerminal(wctx, id); err != nil || v2.Record.Status != store.RunSucceeded {
			t.Fatalf("run %s: %v %v", id, v2.Record.Status, err)
		}
	}
	ref, _ := v.e.Submit(ctx, runtime.SubmitRequest{Definition: v.agents["bot"], Input: runtime.TextInput("hello")})
	wait(ref.RunID)
	v.clk.add(15 * time.Hour) // next midnight
	m.Tick(ctx)
	got := m.List("local")[0]
	if got.LastRunID == "" || got.LastError != "" {
		t.Fatalf("no consolidation: %+v", got)
	}
	wait(got.LastRunID)
	if r, _ := v.e.Get(ctx, got.LastRunID); r.Record.TaskID != runtime.ConsolidationTask("bot", "") {
		t.Fatalf("task: %s", r.Record.TaskID)
	}
	// nothing new the next day: no run, slot handled
	v.clk.add(24 * time.Hour)
	m.Tick(ctx)
	if n := len(runs(t, v.e)); n != 2 {
		t.Fatalf("runs: %d", n)
	}
	if after := m.List("local")[0]; after.LastError != "" || !after.LastSlot.After(got.LastSlot) {
		t.Fatalf("state: %+v", after)
	}
}
