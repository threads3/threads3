package prebuilt

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/internal/clip"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// lastUserInput is the latest user input message (ID and text).
func lastUserInput(msgs []schema.Message) (string, string) {
	for i := len(msgs) - 1; i >= 0; i-- {
		if isUserInput(msgs[i]) {
			if t := strings.TrimSpace(schema.Text(msgs[i].Content)); t != "" {
				return msgs[i].ID, t
			}
		}
	}
	return "", ""
}

// firstLine is s's first line, at most n runes.
func firstLine(s string, n int) string {
	s, _, _ = strings.Cut(s, "\n")
	return clip.Ellipsis(s, n)
}

// ——— LLMToolSelector ———

// ToolSelectorConfig tunes LLMToolSelector.
type ToolSelectorConfig struct {
	// Model picks the tools (nil = the agent's model).
	Model model.Model
	// Threshold: select only when more tools are offered (default 15).
	Threshold int
	// Max tools kept (default 8); Always (globs) are kept besides them.
	Max    int
	Always []string
}

type selection struct {
	At     string   `json:"at"` // the user message the pick answers
	Picked []string `json:"picked"`
}

var selectionChannel = kernel.NewChannel[selection]("tool_selection")

type toolSelector struct{ cfg ToolSelectorConfig }

// LLMToolSelector asks a model which tools matter for the latest user
// message when many are offered and sends only those (LangChain's
// LLMToolSelectorMiddleware). The pick is kept per user message in the
// "tool_selection" channel, so the run's follow-up calls and a recovered
// thread see the same tools; a failed selection keeps every tool.
func LLMToolSelector(cfg ToolSelectorConfig) agentkit.Middleware {
	if cfg.Threshold <= 0 {
		cfg.Threshold = 15
	}
	if cfg.Max <= 0 {
		cfg.Max = 8
	}
	return &toolSelector{cfg}
}

func (s *toolSelector) Name() string                  { return "tool_selector" }
func (s *toolSelector) Channels() []kernel.ChannelDef { return []kernel.ChannelDef{selectionChannel} }

func (s *toolSelector) WrapModelCall(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
	if len(r.Tools) <= s.cfg.Threshold || r.ToolChoice == "none" {
		return next(ctx, r)
	}
	at, q := lastUserInput(r.Messages)
	if q == "" {
		return next(ctx, r)
	}
	sel, _ := selectionChannel.Lookup(r.State)
	fresh := sel.At != at
	if fresh {
		picked, err := s.pick(ctx, r, q)
		if err != nil {
			agentkit.EmitNote(ctx, agentkit.Note{Middleware: s.Name(), Hook: "wrap_model_call", Note: "selection failed, all tools kept: " + err.Error()})
			return next(ctx, r)
		}
		sel = selection{At: at, Picked: picked}
	}
	keep := map[string]bool{}
	for i, n := range sel.Picked {
		if i < s.cfg.Max {
			keep[n] = true
		}
	}
	var tools []tool.Tool
	for _, t := range r.Tools {
		if n := t.Spec().Name; keep[n] || matchGlob(s.cfg.Always, n) {
			tools = append(tools, t)
		}
	}
	cp := *r
	if len(tools) > 0 {
		cp.Tools = tools
	}
	resp, err := next(ctx, &cp)
	if err != nil || resp == nil || !fresh {
		return resp, err
	}
	out := *resp
	out.Writes = append(append([]kernel.Write(nil), resp.Writes...), selectionChannel.Set(sel))
	return &out, nil
}

func (s *toolSelector) pick(ctx context.Context, r *agentkit.ModelRequest, q string) ([]string, error) {
	var list strings.Builder
	for _, t := range r.Tools {
		sp := t.Spec()
		fmt.Fprintf(&list, "- %s: %s\n", sp.Name, firstLine(sp.Description, 160))
	}
	m := s.cfg.Model
	if m == nil {
		m = r.Model
	}
	st, err := m.Stream(ctx, &model.Request{
		System:     "You select tools for an AI agent. Reply with a JSON array of tool names only, most relevant first.",
		ToolChoice: "none", MaxOutputTokens: 400,
		Messages: []schema.Message{agentkit.UserText(fmt.Sprintf("User request:\n%s\n\nAvailable tools:\n%s\nPick at most %d tools that could help.", q, list.String(), s.cfg.Max))},
	})
	if err != nil {
		return nil, err
	}
	msg, err := model.Collect(st, nil)
	if err != nil {
		return nil, err
	}
	raw := schema.Text(msg.Content)
	if i, j := strings.Index(raw, "["), strings.LastIndex(raw, "]"); i >= 0 && j > i {
		raw = raw[i : j+1]
	}
	var picked []string
	if err := json.Unmarshal([]byte(raw), &picked); err != nil {
		return nil, fmt.Errorf("selector reply is not a JSON array")
	}
	return picked, nil
}

// ——— ToolSearch ———

// ToolSearchConfig tunes ToolSearch.
type ToolSearchConfig struct {
	// Threshold: defer tools only when more are offered (default 20).
	Threshold int
	// Always stay offered (globs).
	Always []string
	// Defer lists tools (globs) deferred whatever the count, like tools
	// whose Spec sets DeferLoading.
	Defer []string
	// Max tools one search loads (default 5).
	Max int
}

type deferredTool struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

var (
	deferredChannel = kernel.NewChannel[[]deferredTool]("tool_search_deferred")
	loadedChannel   = kernel.NewReducedChannel("tool_search_loaded", kernel.Append[string])
)

const toolSearchName = "tool_search"

type toolSearch struct{ cfg ToolSearchConfig }

// ToolSearch hides tools when there are many (provider tool search), and
// always the ones marked to defer (Spec.DeferLoading, Defer globs): the
// model sees tool_search, the other tools (Always ones when there are
// many) and the ones it loaded in this thread; tool_search finds hidden
// tools by keyword and loads them for the next model call.
func ToolSearch(cfg ToolSearchConfig) agentkit.Middleware {
	if cfg.Threshold <= 0 {
		cfg.Threshold = 20
	}
	if cfg.Max <= 0 {
		cfg.Max = 5
	}
	return &toolSearch{cfg}
}

func (t *toolSearch) Name() string { return "tool_search" }
func (t *toolSearch) Channels() []kernel.ChannelDef {
	return []kernel.ChannelDef{deferredChannel, loadedChannel}
}

func (t *toolSearch) SystemPrompt(kernel.State) string {
	return "Some tools are not shown yet. When you need a capability you do not see, call tool_search with keywords; the matching tools become available on your next step."
}

func (t *toolSearch) WrapModelCall(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
	many := len(r.Tools) > t.cfg.Threshold
	loaded := loadedChannel.Get(r.State)
	var kept []tool.Tool
	var deferred []deferredTool
	for _, tl := range r.Tools {
		sp := tl.Spec()
		marked := sp.DeferLoading || matchGlob(t.cfg.Defer, sp.Name)
		if sp.Name == toolSearchName || (!marked && (!many || matchGlob(t.cfg.Always, sp.Name))) || slices.Contains(loaded, sp.Name) {
			kept = append(kept, tl)
			continue
		}
		deferred = append(deferred, deferredTool{sp.Name, firstLine(sp.Description, 200)})
	}
	if len(deferred) == 0 {
		return next(ctx, r)
	}
	cp := *r
	cp.Tools = kept
	resp, err := next(ctx, &cp)
	if err != nil || resp == nil {
		return resp, err
	}
	if prev, _ := deferredChannel.Lookup(r.State); slices.Equal(prev, deferred) {
		return resp, nil
	}
	out := *resp
	out.Writes = append(append([]kernel.Write(nil), resp.Writes...), deferredChannel.Set(deferred))
	return &out, nil
}

func (t *toolSearch) Tools() []tool.Tool {
	return []tool.Tool{tool.Func(tool.Spec{
		Name: toolSearchName, Version: "1", Effect: tool.EffectReadOnly,
		Description: "Find tools that are not shown yet by keywords and load them for your next step.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"query":{"type":"string"}},"required":["query"],"additionalProperties":false}`),
	}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var a struct {
			Query string `json:"query"`
		}
		if json.Unmarshal(c.Input, &a) != nil || strings.TrimSpace(a.Query) == "" {
			return tool.TextResult("query required", true), nil
		}
		st, ok := agentkit.ToolState(ctx)
		if !ok {
			return tool.TextResult("tool search unavailable", true), nil
		}
		words := strings.Fields(strings.ToLower(a.Query))
		type hit struct {
			d     deferredTool
			score int
		}
		var hits []hit
		for _, d := range deferredChannel.Get(st) {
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
		if len(hits) > t.cfg.Max {
			hits = hits[:t.cfg.Max]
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
		agentkit.ToolWrites(ctx, loadedChannel.Set(names))
		return tool.TextResult("loaded for your next step:\n"+strings.TrimRight(b.String(), "\n"), false), nil
	})}
}

var (
	_ agentkit.WrapModelCallHook = (*toolSelector)(nil)
	_ agentkit.WrapModelCallHook = (*toolSearch)(nil)
	_ agentkit.ToolProvider      = (*toolSearch)(nil)
	_ agentkit.PromptProvider    = (*toolSearch)(nil)
)
