package model_test

import (
	"math"
	"testing"

	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

func TestPricingCostAndLookup(t *testing.T) {
	p := model.Pricing{InputPerMTok: 3, OutputPerMTok: 15, CacheReadPerMTok: 0.3, CacheWritePerMTok: 3.75}
	if _, ok := p.Cost(schema.Usage{InputTokens: 1000}); ok {
		t.Fatal("unknown usage must return ok=false")
	}
	usd, ok := p.Cost(schema.Usage{
		InputTokens:      1_000_000,
		OutputTokens:     500_000,
		CacheReadTokens:  2_000_000,
		CacheWriteTokens: 1_000_000,
		Known:            true,
	})
	want := 3.0 + 7.5 + 0.6 + 3.75
	if !ok || math.Abs(usd-want) > 1e-9 {
		t.Fatalf("cost=%v ok=%v want=%v", usd, ok, want)
	}

	tbl := model.DefaultPricing()
	got, ok := tbl.Lookup(model.Info{Provider: "anthropic", Model: "claude-sonnet-4-5"})
	if !ok || got.InputPerMTok != 3.0 {
		t.Fatalf("claude-sonnet lookup: %+v %v", got, ok)
	}
	// More specific glob (gpt-5-mini*) must win over broader glob (gpt-5*).
	mini, ok := tbl.Lookup(model.Info{Provider: "openai", Model: "gpt-5-mini"})
	if !ok || mini.InputPerMTok != 0.25 {
		t.Fatalf("gpt-5-mini lookup: %+v %v", mini, ok)
	}
	// Exact entry overrides glob.
	tbl["openai:gpt-5-mini"] = model.Pricing{InputPerMTok: 0.1, OutputPerMTok: 0.5}
	exact, ok := tbl.Lookup(model.Info{Provider: "openai", Model: "gpt-5-mini"})
	if !ok || exact.InputPerMTok != 0.1 {
		t.Fatalf("exact override failed: %+v %v", exact, ok)
	}
}
