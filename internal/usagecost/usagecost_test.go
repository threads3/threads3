package usagecost

import (
	"strings"
	"testing"

	"github.com/threads3/threads3/model/catalog"
	"github.com/threads3/threads3/schema"
)

func TestCostUsesPerCallTiersAndKeepsKnownCalls(t *testing.T) {
	cat, err := catalog.LoadCatalog(strings.NewReader(`{"version":1,"models":[
{"provider":"test","id":"tiered","display":"Tiered","context":100000,"max_output":100,"inputs":["text"],"features":{"tools":true},"price":{"input_per_mtok":1,"output_per_mtok":1,"tiers":[{"above_input_tokens":1000,"input_per_mtok":10,"output_per_mtok":10}]}}
]}`))
	if err != nil {
		t.Fatal(err)
	}
	a := New(cat)
	// Together these cross the tier threshold; individually they do not.
	a.Add("test", "tiered", &schema.Usage{InputTokens: 600, OutputTokens: 1, Known: true})
	a.Add("test", "tiered", &schema.Usage{InputTokens: 600, OutputTokens: 1, Known: true})
	a.Add("test", "tiered", nil)
	got := a.Summary()
	want := (600.0 + 1 + 600.0 + 1) / 1_000_000
	if got.CostUSD < want-1e-12 || got.CostUSD > want+1e-12 {
		t.Fatalf("cost %.12f want %.12f", got.CostUSD, want)
	}
	if got.CostComplete || got.UnknownCalls != 1 {
		t.Fatalf("complete %v unknown %d", got.CostComplete, got.UnknownCalls)
	}
}

func TestLegacyOpenAIUsageIsNormalized(t *testing.T) {
	cat, err := catalog.LoadCatalog(strings.NewReader(`{"version":1,"models":[
{"provider":"openai","id":"gpt-test","display":"GPT","context":100000,"max_output":100,"inputs":["text"],"features":{"tools":true},"price":{"input_per_mtok":1,"output_per_mtok":1,"cache_read_per_mtok":0.1},"price_known":true}
]}`))
	if err != nil {
		t.Fatal(err)
	}
	a := New(cat)
	// Legacy OpenAI entries had no provider and counted the 70 cached tokens
	// in InputTokens. The current contract expects 30 uncached + 70 cached.
	a.Add("", "gpt-test", &schema.Usage{InputTokens: 100, OutputTokens: 10, CacheReadTokens: 70, Known: true})
	got := a.Summary()
	if got.Total.InputTokens != 30 || got.Total.CacheReadTokens != 70 {
		t.Fatalf("legacy total %+v", got.Total)
	}
	want := (30.0*1 + 10.0*1 + 70.0*0.1) / 1_000_000
	if got.CostUSD < want-1e-12 || got.CostUSD > want+1e-12 {
		t.Fatalf("cost %.12f want %.12f", got.CostUSD, want)
	}
}

func TestSameModelIDAcrossProvidersKeepsProviderSpecificPrices(t *testing.T) {
	cat, err := catalog.LoadCatalog(strings.NewReader(`{"version":1,"models":[
{"provider":"a","id":"shared","display":"Shared A","context":100000,"max_output":100,"inputs":["text"],"features":{"tools":true},"price":{"input_per_mtok":1}},
{"provider":"b","id":"shared","display":"Shared B","context":100000,"max_output":100,"inputs":["text"],"features":{"tools":true},"price":{"input_per_mtok":2}}
]}`))
	if err != nil {
		t.Fatal(err)
	}
	a := New(cat)
	a.Add("a", "shared", &schema.Usage{InputTokens: 1_000_000, Known: true})
	a.Add("b", "shared", &schema.Usage{InputTokens: 1_000_000, Known: true})
	got := a.Summary()
	if got.CostUSD != 3 || !got.CostComplete {
		t.Fatalf("cost %.12f complete=%v unpriced=%v", got.CostUSD, got.CostComplete, got.UnpricedModels)
	}
}
