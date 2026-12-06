package deep_test

import (
	"strings"
	"testing"

	"github.com/threads3/threads3/agent/contextplan"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
)

func TestContextPipelineWritesPlanAndTrace(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{text("a1"), text("SUMMARY"), text("a2")}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(),
		deep.WithSummarization(deep.SummarizationConfig{Trigger: 1, KeepMessages: 1}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "pipeline-plan", deep.Prompt("q1")); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "pipeline-plan", deep.Prompt("q2")); err != nil {
		t.Fatal(err)
	}
	entries, err := a.Entries(ctx, "pipeline-plan")
	if err != nil {
		t.Fatal(err)
	}
	var plans []contextplan.EntryData
	for _, e := range entries {
		if e.Type != contextplan.ContextPlan.Name() {
			continue
		}
		d, err := contextplan.ContextPlan.Decode(e)
		if err != nil {
			t.Fatal(err)
		}
		plans = append(plans, d)
	}
	if len(plans) != 2 {
		t.Fatalf("context plans %d, want one per successful main-model call", len(plans))
	}
	last := plans[len(plans)-1]
	var summarize, cache bool
	for _, d := range last.Trace {
		summarize = summarize || d.Transform == "summarize"
		cache = cache || d.Transform == "cache_layout"
	}
	if !summarize || !cache {
		t.Fatalf("trace missing summarize/cache_layout: %+v", last.Trace)
	}
	if len(last.Sections) == 0 || last.TotalTokens <= 0 || last.InputLimit <= 0 {
		t.Fatalf("invalid plan entry %+v", last)
	}
	var names []string
	for _, s := range last.Sections {
		names = append(names, s.Name)
	}
	if !strings.Contains(strings.Join(names, ","), "history") {
		t.Fatalf("planned sections %v", names)
	}
}

func TestContextPipelineCanBeReplacedByName(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{text("a1")}})
	replacement := contextplan.Middleware(contextplan.Config{})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithMiddleware(replacement))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "pipeline-replaced", deep.Prompt("q")); err != nil {
		t.Fatal(err)
	}
	entries, err := a.Entries(ctx, "pipeline-replaced")
	if err != nil {
		t.Fatal(err)
	}
	plans := 0
	for _, e := range entries {
		if e.Type == contextplan.ContextPlan.Name() {
			plans++
		}
	}
	if plans != 1 {
		t.Fatalf("replacement pipeline plans %d", plans)
	}
	for _, e := range entries {
		if e.Type != contextplan.ContextPlan.Name() {
			continue
		}
		d, err := contextplan.ContextPlan.Decode(e)
		if err != nil {
			t.Fatal(err)
		}
		for _, decision := range d.Trace {
			if decision.Transform == "cache_layout" {
				t.Fatal("default pipeline was not replaced")
			}
		}
	}
}
