package code

import (
	"context"

	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model/catalog"
	"github.com/threads3/threads3/schema"
)

// UsageSummary aggregates provider-reported usage persisted on a thread.
// Unknown calls are assistant/tool-adjacent model calls whose adapter did
// not report complete usage.
type UsageSummary struct {
	Total       schema.Usage
	Models      map[string]schema.Usage
	UnknownCall int
	// CostUSD is the catalog-priced total. CostComplete is false when any
	// call has unknown usage or no catalog price card.
	CostUSD      float64
	CostComplete bool
}

// ThreadUsage reads the thread log and aggregates model usage, including
// usage telemetry written outside assistant messages (for example by
// summarization).
func (a *Agent) ThreadUsage(ctx context.Context, thread string) (*UsageSummary, error) {
	entries, err := a.Entries(ctx, thread)
	if err != nil {
		return nil, err
	}
	out := &UsageSummary{Total: schema.Usage{Known: true}, Models: map[string]schema.Usage{}}
	byModel := map[string]*schema.Usage{}
	providers := map[string]string{}
	providerConflict := map[string]bool{}
	unknown := 0
	for _, e := range entries {
		switch e.Type {
		case log.Message.Name():
			m, err := log.Message.Decode(e)
			if err != nil || m.Role != schema.RoleAssistant {
				continue
			}
			name := m.Model
			if name == "" {
				name = "unknown"
			}
			if m.Provider != "" {
				if prev := providers[name]; prev != "" && prev != m.Provider {
					providerConflict[name] = true
				}
				providers[name] = m.Provider
			}
			cur := byModel[name]
			if cur == nil {
				cur = &schema.Usage{Known: true}
				byModel[name] = cur
			}
			if m.Usage == nil {
				cur.Known = false
				unknown++
			} else {
				cur.Add(m.Usage)
				if !m.Usage.Known {
					unknown++
				}
			}
		case log.Usage.Name():
			d, err := log.Usage.Decode(e)
			if err != nil {
				continue
			}
			name := d.Model
			if name == "" {
				name = "unknown"
			}
			if d.Provider != "" {
				if prev := providers[name]; prev != "" && prev != d.Provider {
					providerConflict[name] = true
				}
				providers[name] = d.Provider
			}
			cur := byModel[name]
			if cur == nil {
				cur = &schema.Usage{Known: true}
				byModel[name] = cur
			}
			u := d.Usage
			cur.Add(&u)
			if !u.Known {
				unknown++
			}
		}
	}
	out.UnknownCall = unknown
	out.CostComplete = len(byModel) > 0
	cat := catalog.DefaultCatalog()
	for name, u := range byModel {
		out.Models[name] = *u
		out.Total.Add(u)
		if !u.Known {
			out.CostComplete = false
		}
		spec := name
		if p := providers[name]; p != "" {
			spec = p + ":" + name
		}
		if providerConflict[name] {
			out.CostComplete = false
			continue
		}
		entry, ok := cat.Lookup(spec)
		if !ok {
			out.CostComplete = false
			continue
		}
		if cost, ok := entry.Cost(*u); ok {
			out.CostUSD += cost
		} else {
			out.CostComplete = false
		}
	}
	return out, nil
}
