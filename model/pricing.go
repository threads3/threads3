package model

import (
	"path"
	"slices"
	"strings"

	"github.com/threads3/threads3/schema"
)

// Pricing holds per-million-token USD rates for a model.
type Pricing struct {
	InputPerMTok      float64 `json:"input_per_mtok"`
	OutputPerMTok     float64 `json:"output_per_mtok"`
	CacheReadPerMTok  float64 `json:"cache_read_per_mtok,omitempty"`
	CacheWritePerMTok float64 `json:"cache_write_per_mtok,omitempty"`
}

// Cost computes the USD cost of u under p. Returns (0, false) when u.Known
// is false. When CacheReadPerMTok / CacheWritePerMTok are zero, cached
// tokens fall back to InputPerMTok.
func (p Pricing) Cost(u schema.Usage) (float64, bool) {
	if !u.Known {
		return 0, false
	}
	cacheRead := p.CacheReadPerMTok
	if cacheRead == 0 {
		cacheRead = p.InputPerMTok
	}
	cacheWrite := p.CacheWritePerMTok
	if cacheWrite == 0 {
		cacheWrite = p.InputPerMTok
	}
	usd := (float64(u.InputTokens)*p.InputPerMTok +
		float64(u.OutputTokens)*p.OutputPerMTok +
		float64(u.CacheReadTokens)*cacheRead +
		float64(u.CacheWriteTokens)*cacheWrite) / 1_000_000
	return usd, true
}

// PriceTable maps model patterns ("provider:model", "model", or globs like
// "anthropic:claude-sonnet-*") to their Pricing. Exact keys win over globs.
type PriceTable map[string]Pricing

// Lookup resolves the pricing for info (trying exact "provider:model",
// exact "model", then sorted glob patterns matching either).
func (t PriceTable) Lookup(info Info) (Pricing, bool) {
	if len(t) == 0 {
		return Pricing{}, false
	}
	full := strings.ToLower(info.Provider + ":" + info.Model)
	mdl := strings.ToLower(info.Model)
	if info.Provider != "" {
		if p, ok := t[full]; ok {
			return p, true
		}
	}
	if p, ok := t[mdl]; ok {
		return p, true
	}
	keys := make([]string, 0, len(t))
	for k := range t {
		keys = append(keys, k)
	}
	// Longest (most specific) glob wins, ties broken lexicographically.
	slices.SortFunc(keys, func(a, b string) int {
		if len(a) != len(b) {
			return len(b) - len(a)
		}
		return strings.Compare(a, b)
	})
	for _, k := range keys {
		kl := strings.ToLower(k)
		if info.Provider != "" {
			if ok, _ := path.Match(kl, full); ok {
				return t[k], true
			}
		}
		if ok, _ := path.Match(kl, mdl); ok {
			return t[k], true
		}
	}
	return Pricing{}, false
}

// DefaultPricing returns a baseline reference PriceTable (USD per 1M tokens)
// for common frontier and open models. Callers may clone and override entries.
func DefaultPricing() PriceTable {
	return PriceTable{
		"anthropic:claude-opus-*":   {InputPerMTok: 15.0, OutputPerMTok: 75.0, CacheReadPerMTok: 1.5, CacheWritePerMTok: 18.75},
		"anthropic:claude-sonnet-*": {InputPerMTok: 3.0, OutputPerMTok: 15.0, CacheReadPerMTok: 0.3, CacheWritePerMTok: 3.75},
		"anthropic:claude-haiku-*":  {InputPerMTok: 0.8, OutputPerMTok: 4.0, CacheReadPerMTok: 0.08, CacheWritePerMTok: 1.0},
		"openai:gpt-5-mini*":        {InputPerMTok: 0.25, OutputPerMTok: 2.0, CacheReadPerMTok: 0.025},
		"openai:gpt-5*":             {InputPerMTok: 1.25, OutputPerMTok: 10.0, CacheReadPerMTok: 0.125},
		"openai:gpt-4o-mini*":       {InputPerMTok: 0.15, OutputPerMTok: 0.6, CacheReadPerMTok: 0.075},
		"openai:gpt-4o*":            {InputPerMTok: 2.5, OutputPerMTok: 10.0, CacheReadPerMTok: 1.25},
		"gemini:gemini-2.5-pro*":    {InputPerMTok: 1.25, OutputPerMTok: 10.0, CacheReadPerMTok: 0.3125},
		"gemini:gemini-2.5-flash*":  {InputPerMTok: 0.15, OutputPerMTok: 0.6, CacheReadPerMTok: 0.0375},
		"deepseek:deepseek-*":       {InputPerMTok: 0.27, OutputPerMTok: 1.1, CacheReadPerMTok: 0.07},
	}
}
