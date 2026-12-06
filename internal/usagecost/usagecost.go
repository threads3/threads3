// Package usagecost aggregates per-call usage and catalog costs.
package usagecost

import (
	"sort"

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

// Aggregator keeps each model call separate. Pricing tiers apply to one
// request's input size, never to the sum of independent calls in a thread.
type Aggregator struct {
	cat       catalog.Catalog
	byModel   map[string]*schema.Usage
	providers map[string]string
	conflicts map[string]bool
	calls     map[string][]record
	unknown   int
}

// New returns an aggregator using cat for prices.
func New(cat catalog.Catalog) *Aggregator {
	if cat == nil {
		cat = catalog.DefaultCatalog()
	}
	return &Aggregator{
		cat:       cat,
		byModel:   map[string]*schema.Usage{},
		providers: map[string]string{},
		conflicts: map[string]bool{},
		calls:     map[string][]record{},
	}
}

// Add records one model call. A nil usage means the provider did not report
// usage for that call.
func (a *Aggregator) Add(provider, name string, u *schema.Usage) {
	if name == "" {
		name = "unknown"
	}
	if provider != "" {
		if prev := a.providers[name]; prev != "" && prev != provider {
			a.conflicts[name] = true
		}
		a.providers[name] = provider
	}
	cur := a.byModel[name]
	if cur == nil {
		cur = &schema.Usage{Known: true}
		a.byModel[name] = cur
	}
	cur.Add(u)
	var rec record
	if u != nil {
		rec.usage = *u
	} else {
		a.unknown++
	}
	if u != nil && !u.Known {
		a.unknown++
	}
	a.calls[name] = append(a.calls[name], rec)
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
		if a.conflicts[name] {
			unpriced[name] = true
			out.CostComplete = false
			continue
		}
		spec := name
		if p := a.providers[name]; p != "" {
			spec = p + ":" + name
		}
		entry, ok := a.cat.Lookup(spec)
		if !ok {
			if name != "unknown" {
				unpriced[name] = true
			}
			out.CostComplete = false
			continue
		}
		for _, call := range a.calls[name] {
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
