package deep

import (
	"context"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

// usageRollupEntries copies the usage recorded inside a delegated child
// thread into entries suitable for the parent thread. Copying is deliberate:
// the parent's next model step must be able to enforce a hierarchical budget
// without opening every child thread again, and ToolOutcome entries commit
// atomically with the task result that made the child usage complete.
//
// Assistant-message usage is the direct cost of the child model. Usage entries
// inside the child are copied as well: they carry auxiliary summarization
// cost and recursively copied usage of deeper sub-agents. The Thread field
// always identifies the thread that originally consumed the tokens, so a
// recursive copy does not masquerade as usage of the intermediate parent.
func usageRollupEntries(entries []log.Entry, childThread string) ([]log.Entry, error) {
	var out []log.Entry
	for _, e := range entries {
		switch e.Type {
		case log.Message.Name():
			m, err := log.Message.Decode(e)
			if err != nil {
				return nil, err
			}
			if m.Role != schema.RoleAssistant {
				continue
			}
			// A missing usage object is still copied as an explicitly unknown
			// call. Token and cost budgets cannot charge unknown usage, but turn
			// budgets and cost-completeness reporting must still know that the
			// model call happened.
			var usage schema.Usage
			if m.Usage != nil {
				usage = *m.Usage
			}
			ue, err := log.Usage.New(log.UsageData{
				Kind:     "subagent",
				Provider: m.Provider,
				Model:    m.Model,
				Usage:    usage,
				Thread:   childThread,
			})
			if err != nil {
				return nil, err
			}
			out = append(out, ue)
		case log.Usage.Name():
			d, err := log.Usage.Decode(e)
			if err != nil {
				return nil, err
			}
			if d.Thread == "" {
				d.Thread = childThread
			}
			ue, err := log.Usage.New(d)
			if err != nil {
				return nil, err
			}
			out = append(out, ue)
		}
	}
	return out, nil
}

// writeSubagentUsage commits a child thread's usage rollup into the parent
// tool outcome. WriteEntries is the atomic middleware/tool state path: either
// the task result and its usage evidence become visible together, or neither
// is committed. That atomicity is what lets budget middleware trust the copy
// after a crash or approval pause instead of trying to guess which part of a
// child invocation was already billed.
func writeSubagentUsage(ctx context.Context, childThread string, entries []log.Entry) error {
	rollup, err := usageRollupEntries(entries, childThread)
	if err != nil {
		return err
	}
	if len(rollup) == 0 {
		return nil
	}
	return agent.WriteEntries(ctx, rollup...)
}
