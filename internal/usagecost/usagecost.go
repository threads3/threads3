// Package usagecost aggregates per-call usage and catalog costs.
package usagecost

import (
	"sort"
	"strings"

	"github.com/threads3/threads3/model/catalog"
	"github.com/threads3/threads3/schema"
)

// Summary is the usage and cost rollup for one thread.
type Summary struct {
	Total          schema.Usage
	Models         map[string]schema.Usage
	UnknownCalls   int
	CostUSD        float64
	CostComplete   bool
	UnpricedModels []string
}

type record struct {
	usage schema.Usage
}

// callKey is the pricing identity of one call group. Provider is part of the
// key because different providers can use the same model identifier with
// different price cards; the public Models rollup still merges by model name
// for compatibility, but cost must never erase that distinction.
type callKey struct {
	provider string
	name     string
}

// Aggregator keeps each model call separate. Pricing tiers apply to one
// request's input size, never to the sum of independent calls in a thread.
type Aggregator struct {
	cat     catalog.Catalog
	byModel map[string]*schema.Usage
	calls   map[callKey][]record
	unknown int
}

// New returns an aggregator using cat for prices.
func New(cat catalog.Catalog) *Aggregator {
	if cat == nil {
		cat = catalog.DefaultCatalog()
	}
	return &Aggregator{
		cat:     cat,
		byModel: map[string]*schema.Usage{},
		calls:   map[callKey][]record{},
	}
}

var legacyTotalInputProviders = map[string]bool{
	"openai": true, "deepseek": true, "qwen": true, "kimi": true, "glm": true,
}

func legacyOpenAIInput(name string, cat catalog.Catalog) bool {
	if entry, ok := cat.Lookup(name); ok {
		return legacyTotalInputProviders[entry.Provider]
	}
	lower := strings.ToLower(name)
	for _, prefix := range []string{"gpt-", "chatgpt-", "o1", "o3", "o4"} {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return false
}

func (a *Aggregator) normalizeUsage(provider, name string, u *schema.Usage) schema.Usage {
	if u == nil {
		return schema.Usage{}
	}
	out := *u
	// schema.Message.Provider and log.UsageData.Provider did not exist before
	// the catalog change. In those legacy entries the OpenAI-compatible
	// adapters still exposed the provider's total input (including cache
	// reads), while the current contract keeps InputTokens uncached. Use the
	// catalog, with an OpenAI model-name fallback, to migrate only those
	// legacy counts; Anthropic and Gemini were already uncached.
	if provider == "" && (out.CacheReadTokens > 0 || out.CacheWriteTokens > 0) && legacyOpenAIInput(name, a.cat) {
		out.InputTokens -= out.CacheReadTokens + out.CacheWriteTokens
		if out.InputTokens < 0 {
			out.InputTokens = 0
		}
	}
	return out
}

// Add records one model call. A nil usage means the provider did not report
// usage for that call.
func (a *Aggregator) Add(provider, name string, u *schema.Usage) {
	if name == "" {
		name = "unknown"
	}
	usage := a.normalizeUsage(provider, name, u)
	cur := a.byModel[name]
	if cur == nil {
		cur = &schema.Usage{Known: true}
		a.byModel[name] = cur
	}
	if u == nil {
		cur.Add(nil)
	} else {
		cur.Add(&usage)
	}
	var rec record
	rec.usage = usage
	if u == nil {
		a.unknown++
	}
	if u != nil && !u.Known {
		a.unknown++
	}
	a.calls[callKey{provider: provider, name: name}] = append(a.calls[callKey{provider: provider, name: name}], rec)
}

// Summary prices every known call independently and rolls up token totals.
func (a *Aggregator) Summary() Summary {
	out := Summary{Total: schema.Usage{Known: true}, Models: map[string]schema.Usage{}, CostComplete: len(a.byModel) > 0}
	unpriced := map[string]bool{}
	for name, u := range a.byModel {
		out.Models[name] = *u
		out.Total.Add(u)
		if !u.Known {
			out.CostComplete = false
		}
	}
	// Price each provider-qualified group independently. Two calls may share a
	// display model ID while belonging to different providers; treating that as
	// a conflict would discard both costs even though the provider attribution
	// makes the correct price card unambiguous.
	for key, calls := range a.calls {
		spec := key.name
		if key.provider != "" {
			spec = key.provider + ":" + key.name
		}
		entry, ok := a.cat.Lookup(spec)
		if !ok {
			if key.name != "unknown" {
				unpriced[key.name] = true
			}
			out.CostComplete = false
			continue
		}
		for _, call := range calls {
			if cost, ok := entry.Cost(call.usage); ok {
				out.CostUSD += cost
			} else {
				out.CostComplete = false
			}
		}
	}
	out.UnknownCalls = a.unknown
	for name := range unpriced {
		out.UnpricedModels = append(out.UnpricedModels, name)
	}
	sort.Strings(out.UnpricedModels)
	return out
}
