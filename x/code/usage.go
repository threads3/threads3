package code

import (
	"context"

	"github.com/threads3/threads3/internal/usagecost"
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
	usage := usagecost.New(catalog.DefaultCatalog())
	for _, e := range entries {
		switch e.Type {
		case log.Message.Name():
			m, err := log.Message.Decode(e)
			if err != nil || m.Role != schema.RoleAssistant {
				continue
			}
			usage.Add(m.Provider, m.Model, m.Usage)
		case log.Usage.Name():
			d, err := log.Usage.Decode(e)
			if err != nil {
				continue
			}
			u := d.Usage
			usage.Add(d.Provider, d.Model, &u)
		}
	}
	sum := usage.Summary()
	out := &UsageSummary{
		Total:        sum.Total,
		Models:       sum.Models,
		UnknownCall:  sum.UnknownCalls,
		CostUSD:      sum.CostUSD,
		CostComplete: sum.CostComplete,
	}
	return out, nil
}
