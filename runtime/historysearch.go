package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/threads3/framework/internal/clip"
	"github.com/threads3/framework/memory"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// historySearchName is the episodic-memory tool (design 22 F6): keyword
// search over this agent's earlier conversations in the same scope, only
// those of the same principal (a shared agent never shows one user's
// sessions to another; consolidation runs are skipped).
const historySearchName = "history_search"

// historyScanRuns bounds how many recent runs one search reads.
const historyScanRuns = 300

func (e *Engine) historySearchTool() tool.Tool {
	return tool.Func(tool.Spec{
		Name: historySearchName, Version: "1", Effect: tool.EffectReadOnly, Idempotent: true,
		Description: "Search your earlier conversations (other sessions of this agent) by keyword; returns matching messages with their session and date.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{
			"query":{"type":"string"},
			"limit":{"type":"integer","minimum":1,"maximum":20}},
			"required":["query"],"additionalProperties":false}`),
	}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var a struct {
			Query string `json:"query"`
			Limit int    `json:"limit"`
		}
		if err := json.Unmarshal(c.Input, &a); err != nil || strings.TrimSpace(a.Query) == "" {
			return tool.TextResult("query required", true), nil
		}
		if a.Limit <= 0 {
			a.Limit = 5
		}
		var entries []memory.Entry
		err := e.readTx(ctx, func(tx store.Tx) error {
			cur, err := tx.Runs().Get(ctx, c.Scope, c.RunID)
			if err != nil {
				return err
			}
			runs, err := tx.Runs().ListRecent(ctx, c.Scope, historyScanRuns)
			if err != nil {
				return err
			}
			seen := map[string]bool{cur.TaskID: true}
			for _, r := range runs { // newest first: the latest run holds the conversation
				_, consolidation := markOf(r.Definition)
				if seen[r.TaskID] || consolidation || r.Definition.Name != cur.Definition.Name || r.Principal != cur.Principal ||
					!store.TerminalRun(r.Status) || r.ParentRunID != "" {
					continue
				}
				seen[r.TaskID] = true
				msgs, err := e.msgs(tx).List(ctx, c.Scope, r.ID)
				if err != nil {
					return err
				}
				for _, m := range msgs {
					if m.Message.Role != schema.RoleUser && m.Message.Role != schema.RoleAssistant {
						continue
					}
					for _, b := range m.Message.Content {
						if b.Type != schema.BlockText || strings.HasPrefix(b.Text, "<") {
							continue // skip injected <memories>/<project_instructions> blocks
						}
						t := b.Text
						if len(t) > 1500 {
							t = clip.Bytes(t, 1500) + "…"
						}
						entries = append(entries, memory.Entry{ID: r.TaskID, Kind: string(m.Message.Role), Content: t, CreatedAt: r.CreatedAt})
					}
				}
			}
			return nil
		})
		if err != nil {
			return tool.TextResult("history search: "+err.Error(), true), nil
		}
		hits := memory.Search(entries, a.Query, a.Limit)
		if len(hits) == 0 {
			return tool.TextResult("no earlier conversation matched", false), nil
		}
		var b strings.Builder
		for _, h := range hits {
			fmt.Fprintf(&b, "[session %s, %s] %s: %s\n", h.ID, h.CreatedAt.Format("2006-01-02"), h.Kind, h.Content)
		}
		return tool.TextResult(strings.TrimRight(b.String(), "\n"), false), nil
	})
}
