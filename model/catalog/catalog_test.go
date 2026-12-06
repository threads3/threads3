package catalog

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

func testEntries() []Model {
	dep := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	return []Model{
		{Provider: "a", ID: "cheap", Display: "Cheap", Context: 1000, MaxOutput: 100, Inputs: []Modality{ModalityText}, Features: Features{Tools: true, ParallelTools: true, StructuredOutput: true}, Price: Price{InputPerMTok: 1, OutputPerMTok: 2}, Aliases: []string{"cheap-latest"}},
		{Provider: "a", ID: "old", Display: "Old", Context: 100, Inputs: []Modality{ModalityText}, Price: Price{InputPerMTok: 1, OutputPerMTok: 1}, Deprecated: &dep},
		{Provider: "b", ID: "vision", Display: "Vision", Context: 2000, Inputs: []Modality{ModalityText, ModalityImage}, Features: Features{Vision: true, Thinking: true, PromptCache: true}, Price: Price{InputPerMTok: 3, OutputPerMTok: 4}},
		{Provider: "b", ID: "cheap", Display: "B Cheap", Context: 1000, Inputs: []Modality{ModalityText}, Price: Price{InputPerMTok: 1, OutputPerMTok: 1}},
	}
}

func loadTest(t *testing.T, entries []Model) Catalog {
	t.Helper()
	var b strings.Builder
	b.WriteString(`{"version":1,"models":[`)
	for i, m := range entries {
		if i > 0 {
			b.WriteByte(',')
		}
		raw, err := jsonMarshal(m)
		if err != nil {
			t.Fatal(err)
		}
		b.WriteString(raw)
	}
	b.WriteString(`]}`)
	c, err := LoadCatalog(strings.NewReader(b.String()))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func jsonMarshal(v any) (string, error) {
	raw, err := json.Marshal(v)
	return string(raw), err
}

func TestLookupListMerge(t *testing.T) {
	c := loadTest(t, testEntries())
	m, ok := c.Lookup("a:cheap")
	if !ok || m.Display != "Cheap" {
		t.Fatalf("exact lookup: %#v %v", m, ok)
	}
	if _, ok := c.Lookup("A:CHEAP-LATEST"); !ok {
		t.Fatal("alias lookup is case-insensitive")
	}
	if _, ok := c.Lookup("cheap"); ok {
		t.Fatal("ambiguous bare id must not resolve")
	}
	if got := c.List(Filter{Input: ModalityImage}); len(got) != 1 || got[0].ID != "vision" {
		t.Fatalf("image filter: %#v", got)
	}
	if got := c.List(Filter{}); len(got) != 3 {
		t.Fatalf("deprecated hidden by default: %#v", got)
	}
	if got := c.List(Filter{IncludeDeprecated: true}); len(got) != 4 {
		t.Fatalf("deprecated included: %#v", got)
	}

	override := loadTest(t, []Model{{Provider: "a", ID: "cheap", Display: "Override", Context: 5, Inputs: []Modality{ModalityText}}})
	merged := Merge(c, override)
	m, ok = merged.Lookup("a:cheap")
	if !ok || m.Display != "Override" || m.Context != 5 {
		t.Fatalf("merge override: %#v %v", m, ok)
	}
	if _, ok := merged.Lookup("b:vision"); !ok {
		t.Fatal("merge kept base entries")
	}
}

func TestEmbeddedCatalog(t *testing.T) {
	c := DefaultCatalog()
	for _, spec := range []string{"anthropic:claude-haiku-4-5", "openai:gpt-5-nano", "gemini:gemini-2.5-flash-lite"} {
		m, ok := c.Lookup(spec)
		if !ok {
			t.Fatalf("missing embedded %s", spec)
		}
		if m.Context <= 0 || len(m.Inputs) == 0 || !m.Features.Tools {
			t.Fatalf("bad embedded entry %s: %#v", spec, m)
		}
	}
	if got := len(c.List(Filter{})); got < 100 {
		t.Fatalf("embedded catalog too small: %d", got)
	}
}

func TestTieredPriceCost(t *testing.T) {
	m := Model{Price: Price{
		InputPerMTok: 1, OutputPerMTok: 2,
		Tiers: []model.PricingTier{{AboveInputTokens: 100, InputPerMTok: 4, OutputPerMTok: 8}},
	}}
	cost, ok := m.Cost(schema.Usage{InputTokens: 101, OutputTokens: 10, Known: true})
	if !ok {
		t.Fatal("unknown cost")
	}
	want := (101.0*4 + 10.0*8) / 1_000_000
	if cost != want {
		t.Fatalf("cost %v want %v", cost, want)
	}
}

func TestCostDistinguishesFreeFromUnknownZeroPrice(t *testing.T) {
	usage := schema.Usage{InputTokens: 100, OutputTokens: 10, Known: true}
	free := Model{PriceKnown: true}
	if cost, ok := free.Cost(usage); !ok || cost != 0 {
		t.Fatalf("free cost %v %v", cost, ok)
	}
	unknown := Model{}
	if _, ok := unknown.Cost(usage); ok {
		t.Fatal("missing zero price treated as free")
	}
}

func TestAliasCannotShadowModelID(t *testing.T) {
	_, err := New([]Model{
		{Provider: "a", ID: "one", Display: "One", Context: 1, Inputs: []Modality{ModalityText}, Aliases: []string{"two"}},
		{Provider: "a", ID: "two", Display: "Two", Context: 1, Inputs: []Modality{ModalityText}},
	})
	if err == nil || !strings.Contains(err.Error(), "conflicts with a model id") {
		t.Fatalf("shadowing alias accepted: %v", err)
	}
	for _, aliases := range [][]string{{"one"}, {"latest", "latest"}} {
		_, err = New([]Model{{Provider: "a", ID: "one", Display: "One", Context: 1, Inputs: []Modality{ModalityText}, Aliases: aliases}})
		if err == nil {
			t.Fatalf("invalid aliases %v accepted", aliases)
		}
	}
}
