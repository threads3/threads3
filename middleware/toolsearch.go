package middleware

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/tool"
)

// ——— ToolSearch (before_model + bundled tool, design 22 F7) ———

// ToolSearch defers tools when there are many (compare provider tool
// search): the model sees tool_search, the Always tools and the ones it
// loaded earlier in the task; tool_search finds deferred tools by
// keyword and loads them for the next model call. Complements
// ToolSelector (which pre-filters every turn without the model asking).
type ToolSearch struct {
	// Threshold: defer only when more tools than this are offered (default 20).
	Threshold int `json:"threshold,omitempty"`
	// Always stays offered.
	Always []string `json:"always,omitempty"`
	// Max tools one search loads (default 5).
	Max int `json:"max,omitempty"`
}

const toolSearchTool = "tool_search"

type deferredTool struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

var (
	tsDeferred = runtime.NewStateKey[[]deferredTool]("tool_search", "deferred")
	tsLoaded   = runtime.NewReducedKey[[]string]("tool_search", "loaded", runtime.ReduceAppend[string](200))
)

func (ToolSearch) Name() string { return "tool_search" }
func (ToolSearch) UsesState()   {}

func (t ToolSearch) threshold() int {
	if t.Threshold > 0 {
		return t.Threshold
	}
	return 20
}

// BeforeModel offers tool_search + Always + loaded tools and records the
// deferred ones for the tool.
func (t ToolSearch) BeforeModel(ctx context.Context, c *runtime.ModelCall) error {
	tools := c.Request.Tools
	if len(tools) <= t.threshold() || c.State == nil {
		return nil
	}
	loaded, _ := tsLoaded.Get(c.State)
	var kept []model.ToolDef
	var deferred []deferredTool
	for _, d := range tools {
		if d.Name == toolSearchTool || slices.Contains(t.Always, d.Name) || slices.Contains(loaded, d.Name) {
			kept = append(kept, d)
			continue
		}
		deferred = append(deferred, deferredTool{d.Name, firstLine(d.Description)})
	}
	if len(deferred) == 0 {
		return nil
	}
	if prev, _ := tsDeferred.Get(c.State); !slices.Equal(prev, deferred) {
		if err := tsDeferred.Set(c.State, deferred); err != nil {
			return err
		}
	}
	c.Request.Tools = kept
	c.Note(t.Name(), fmt.Sprintf("deferred %d tool(s); %d offered", len(deferred), len(kept)))
	return nil
}

func firstLine(s string) string {
	s, _, _ = strings.Cut(s, "\n")
	return runeClip(s, 200)
}

func runeClip(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "…"
}

// SystemPrompt tells the model how to reach deferred tools.
func (t ToolSearch) SystemPrompt(c *runtime.ModelCall) string {
	return "Some tools are not shown yet. When you need a capability you do not see, call tool_search with keywords; the matching tools become available on your next step."
}

// Tools bundles tool_search.
func (t ToolSearch) Tools() []tool.Tool {
	max := t.Max
	if max <= 0 {
		max = 5
	}
	return []tool.Tool{tool.Func(tool.Spec{
		Name: toolSearchTool, Version: "1", Effect: tool.EffectReadOnly,
		Description: "Find tools that are not shown yet by keywords and load them for your next step.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"query":{"type":"string"}},"required":["query"],"additionalProperties":false}`),
	}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var a struct {
			Query string `json:"query"`
		}
		if json.Unmarshal(c.Input, &a) != nil || strings.TrimSpace(a.Query) == "" {
			return tool.TextResult("query required", true), nil
		}
		st := runtime.ToolState(c)
		if st == nil {
			return tool.TextResult("tool search unavailable", true), nil
		}
		deferred, _ := tsDeferred.Get(st)
		words := strings.Fields(strings.ToLower(a.Query))
		type hit struct {
			d     deferredTool
			score int
		}
		var hits []hit
		for _, d := range deferred {
			text := strings.ToLower(d.Name + " " + strings.ReplaceAll(d.Name, "_", " ") + " " + d.Description)
			n := 0
			for _, w := range words {
				if strings.Contains(text, w) {
					n++
				}
			}
			if n > 0 {
				hits = append(hits, hit{d, n})
			}
		}
		slices.SortStableFunc(hits, func(x, y hit) int { return y.score - x.score })
		if len(hits) > max {
			hits = hits[:max]
		}
		if len(hits) == 0 {
			return tool.TextResult("no hidden tool matched; try other keywords", false), nil
		}
		names := make([]string, len(hits))
		var b strings.Builder
		for i, h := range hits {
			names[i] = h.d.Name
			fmt.Fprintf(&b, "- %s: %s\n", h.d.Name, h.d.Description)
		}
		if err := tsLoaded.Update(st, names); err != nil {
			return tool.TextResult("tool search: "+err.Error(), true), nil
		}
		return tool.TextResult("loaded for your next step:\n"+strings.TrimRight(b.String(), "\n"), false), nil
	})}
}

func (ToolSearch) Placement() runtime.Placement {
	return runtime.Placement{Phase: runtime.PhaseContext, After: []string{"tool_selector"}}
}

var (
	_ runtime.BeforeModelHook    = ToolSearch{}
	_ runtime.MiddlewareTools    = ToolSearch{}
	_ runtime.MiddlewarePrompt   = ToolSearch{}
	_ runtime.StatefulMiddleware = ToolSearch{}
)
