package contextplan_test

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/agent/contextplan"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/model/catalog"
	"github.com/threads3/threads3/schema"
)

func msg(id string, role schema.Role, text string) schema.Message {
	return schema.Message{ID: id, Role: role, Content: []schema.Block{{Type: schema.BlockText, Text: text}}}
}

func TestPlanSectionsAndEntryGolden(t *testing.T) {
	req := &model.Request{
		System: "Base instructions.\n\n## Skills\nUse skills carefully.\n\n## Memory\nRemember little.",
		Messages: []schema.Message{
			msg("u1", schema.RoleUser, "hello"),
			msg("a1", schema.RoleAssistant, "hi"),
		},
		Tools: []model.ToolDef{{Name: "read_file", Description: "read", InputSchema: json.RawMessage(`{"type":"object"}`)}},
	}
	p := contextplan.NewPlan(req, catalog.Model{Provider: "test", ID: "model", Context: 1000}, contextplan.Budget{})
	if len(p.Sections) != 5 {
		t.Fatalf("sections %+v", p.Sections)
	}
	names := []string{p.Sections[0].Name, p.Sections[1].Name, p.Sections[2].Name, p.Sections[3].Name, p.Sections[4].Name}
	want := []string{"system.base", "system.skills", "system.memory", "tools", "history"}
	for i := range want {
		if names[i] != want[i] {
			t.Fatalf("names %v want %v", names, want)
		}
	}
	if !p.Sections[0].Sticky || p.Sections[4].Sticky || p.Sections[4].Priority >= p.Sections[0].Priority {
		t.Fatalf("bad section metadata %+v", p.Sections)
	}
	p.Record("test", "inspect", "history", "golden", p.Tokens())
	e, err := p.Entry()
	if err != nil {
		t.Fatal(err)
	}
	var data any
	if err := json.Unmarshal(e.Data, &data); err != nil {
		t.Fatal(err)
	}
	pretty, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	golden, err := os.ReadFile("testdata/plan.golden.json")
	if err != nil {
		t.Fatal(err)
	}
	if string(pretty)+"\n" != string(golden) {
		t.Fatalf("plan golden mismatch:\n%s", pretty)
	}
	if req.System != "Base instructions.\n\n## Skills\nUse skills carefully.\n\n## Memory\nRemember little." {
		t.Fatal("NewPlan mutated input request")
	}
}

type memStore struct{ files map[string][]byte }

func (m *memStore) Put(ctx context.Context, key string, data []byte) (string, []log.Entry, error) {
	if m.files == nil {
		m.files = map[string][]byte{}
	}
	p := "/offload/" + key
	m.files[p] = append([]byte(nil), data...)
	return p, nil, nil
}

func toolResult(id, text string) schema.Message {
	return schema.Message{ID: "r-" + id, Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockToolResult, ToolCallID: id,
		Content: []schema.Block{{Type: schema.BlockText, Text: text}}}}}
}

func TestOffloadAndClearDoNotTouchRecentMessages(t *testing.T) {
	old := strings.Repeat("large result ", 200)
	req := &model.Request{Messages: []schema.Message{
		toolResult("old", old), toolResult("middle", old), msg("u", schema.RoleUser, "latest"),
	}}
	p := contextplan.NewPlan(req, catalog.Model{Context: 100}, contextplan.Budget{})
	store := &memStore{}
	err := contextplan.OffloadResults(contextplan.OffloadResultsConfig{Store: store, ThresholdTokens: 10, KeepRecent: 1}).Apply(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	if len(store.files) != 2 {
		t.Fatalf("offloaded %d files", len(store.files))
	}
	if got := p.Request.Messages[2].Content[0].Text; got != "latest" {
		t.Fatalf("recent message changed: %q", got)
	}
	if !strings.Contains(p.Request.Messages[0].Content[0].Content[0].Text, "/offload/") {
		t.Fatalf("old result not replaced: %+v", p.Request.Messages[0].Content[0])
	}
	if len(p.Trace) != 1 || p.Trace[0].Transform != "offload_results" {
		t.Fatalf("trace %+v", p.Trace)
	}

	err = contextplan.ClearToolResults(contextplan.ClearToolResultsConfig{TriggerFraction: 0.01, KeepRecent: 1, Placeholder: "cleared"}).Apply(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	if got := p.Request.Messages[0].Content[0].Content[0].Text; got != "cleared" {
		t.Fatalf("old result not cleared: %q", got)
	}
	if len(req.Messages[0].Content[0].Content) != 1 || req.Messages[0].Content[0].Content[0].Text != old {
		t.Fatal("transform mutated original request")
	}
}

func TestTruncateArgsAndCacheLayout(t *testing.T) {
	long := strings.Repeat("x", 100)
	input, _ := json.Marshal(map[string]string{"content": long})
	req := &model.Request{Messages: []schema.Message{{ID: "a", Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c", ToolName: "write_file", Input: input}}}}}
	p := contextplan.NewPlan(req, catalog.Model{Context: 10}, contextplan.Budget{})
	if err := contextplan.TruncateArgs(contextplan.TruncateArgsConfig{TriggerFraction: 0.01, MaxChars: 20, Tools: []string{"write_file"}, Suffix: "…"}).Apply(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	var got map[string]string
	if err := json.Unmarshal(p.Request.Messages[0].Content[0].Input, &got); err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(got["content"], "…") || len(got["content"]) <= 20 {
		t.Fatalf("truncated input %q", got["content"])
	}
	if err := contextplan.CacheLayout(contextplan.CacheLayoutConfig{TTL: "1h"}).Apply(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	if string(p.Request.Options["anthropic.cache"]) != `"1h"` {
		t.Fatalf("cache option %s", p.Request.Options["anthropic.cache"])
	}
	if len(req.Options) != 0 {
		t.Fatal("cache layout mutated original options")
	}
}

type exactEstimator struct{ n int64 }

func (e exactEstimator) EstimateTokens(*model.Request) int64 { return e.n }

func TestEstimatorControlsBudgetAndFit(t *testing.T) {
	req := &model.Request{Messages: []schema.Message{
		msg("u1", schema.RoleUser, "one"), msg("a1", schema.RoleAssistant, "two"), msg("u2", schema.RoleUser, "three"),
	}}
	mw := contextplan.Middleware(contextplan.Config{Model: catalog.Model{Context: 1000}, Budget: contextplan.Budget{MaxInputTokens: 10},
		Estimator: exactEstimator{n: 30}, Transforms: []contextplan.Transform{contextplan.Fit()}})
	seen := 0
	h := mw.(interface {
		WrapModel(agent.ModelHandler) agent.ModelHandler
	}).WrapModel(func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
		seen = len(req.Messages)
		return &agent.ModelResponse{Message: schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn}}, nil
	})
	resp, err := h(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if seen != 1 {
		t.Fatalf("fit left %d messages", seen)
	}
	var plans int
	for _, e := range resp.Entries {
		if e.Type == contextplan.ContextPlan.Name() {
			plans++
		}
	}
	if plans != 1 {
		t.Fatalf("context_plan entries %d", plans)
	}
}

type errStore struct{}

func (errStore) Put(context.Context, string, []byte) (string, []log.Entry, error) {
	return "", nil, os.ErrPermission
}

func TestOffloadFailureKeepsOriginalResult(t *testing.T) {
	old := strings.Repeat("large result ", 200)
	req := &model.Request{Messages: []schema.Message{toolResult("old", old), msg("u", schema.RoleUser, "latest")}}
	p := contextplan.NewPlan(req, catalog.Model{Context: 100}, contextplan.Budget{})
	err := contextplan.OffloadResults(contextplan.OffloadResultsConfig{Store: errStore{}, ThresholdTokens: 10, KeepRecent: 1}).Apply(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	if got := p.Request.Messages[0].Content[0].Content[0].Text; got != old {
		t.Fatalf("offload failure changed result: %q", got)
	}
}

func TestFitDoesNotOrphanActiveToolResult(t *testing.T) {
	input, _ := json.Marshal(map[string]string{"x": "y"})
	req := &model.Request{Messages: []schema.Message{
		msg("u1", schema.RoleUser, strings.Repeat("big ", 100)),
		{ID: "a1", Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "read_file", Input: input}}},
		{ID: "r1", Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockToolResult, ToolCallID: "c1", Content: []schema.Block{{Type: schema.BlockText, Text: strings.Repeat("result ", 100)}}}}},
	}}
	p := contextplan.NewPlan(req, catalog.Model{Context: 20}, contextplan.Budget{})
	if err := contextplan.Fit().Apply(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	if len(p.Request.Messages) != 3 {
		t.Fatalf("fit split active tool turn: %+v", p.Request.Messages)
	}
}
