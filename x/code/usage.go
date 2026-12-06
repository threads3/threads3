package code

import (
	"context"

	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

// UsageSummary aggregates provider-reported usage persisted on a thread.
// Unknown calls are assistant/tool-adjacent model calls whose adapter did
// not report complete usage.
type UsageSummary struct {
	Total       schema.Usage
	Models      map[string]schema.Usage
	UnknownCall int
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
	for name, u := range byModel {
		out.Models[name] = *u
		out.Total.Add(u)
	}
	return out, nil
}
