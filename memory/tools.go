package memory

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/threads3/threads3/internal/tokens"
	"github.com/threads3/threads3/tool"
)

// Access is one call's view of the store: which kinds memory_write may
// target, which entries it sees and may delete. Hosts derive it from the
// call (the engine: agent name, principal, consolidation mode; deep: the
// agent runtime).
type Access struct {
	// Write maps memory_write's kind values to store kinds; a value
	// missing here is refused (Refusal explains why, "" = generic).
	Write   map[string]string
	Refusal string
	// Visible reports whether entries of a store kind are shown to the
	// call (search, prompt block); Deletable whether it may delete them
	// (nil = visible and not the organization's).
	Visible   func(kind string) bool
	Deletable func(kind string) bool
	// Label shows a store kind to the model (nil = the kind itself).
	Label func(kind string) string
	// Source is stored with written entries (e.g. the run id); Written is
	// told about each saved entry (events).
	Source  string
	Written func(Entry)
}

func (a Access) label(kind string) string {
	if a.Label != nil {
		if l := a.Label(kind); l != "" {
			return l
		}
	}
	return kind
}

func (a Access) deletable(kind string) bool {
	if a.Deletable != nil {
		return a.Deletable(kind)
	}
	return kind != KindOrg && (a.Visible == nil || a.Visible(kind))
}

// ToolsConfig configures AccessTools.
type ToolsConfig struct {
	Store Store
	// Kinds are memory_write's kind values (the first is the default);
	// Help describes them.
	Kinds []string
	Help  string
	// WriteEffect is memory_write's / memory_delete's effect (default
	// external_write).
	WriteEffect tool.Effect
	Access      func(ctx context.Context, c tool.Call) Access
}

// AccessTools returns memory_write, memory_search and memory_delete over one
// store, governed per call by cfg.Access: the engine and deep agents
// share them.
func AccessTools(cfg ToolsConfig) []tool.Tool {
	if cfg.WriteEffect == "" {
		cfg.WriteEffect = tool.EffectExternalWrite
	}
	kinds, _ := json.Marshal(cfg.Kinds)
	write := tool.Func(tool.Spec{Name: "memory_write", Version: "1", Effect: cfg.WriteEffect,
		Description: "Save a durable note that later conversations will see: one lasting fact, preference or constraint, " +
			"self-contained. Only write when the user asks to remember something or a stable preference appears; never store secrets. " + cfg.Help,
		InputSchema: json.RawMessage(`{"type":"object","properties":{"content":{"type":"string","maxLength":2048},"kind":{"type":"string","enum":` +
			string(kinds) + `}},"required":["content"],"additionalProperties":false}`)},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			var in struct{ Content, Kind string }
			if err := json.Unmarshal(c.Input, &in); err != nil {
				return tool.TextResult("bad input: "+err.Error(), true), nil
			}
			if in.Kind == "" && len(cfg.Kinds) > 0 {
				in.Kind = cfg.Kinds[0]
			}
			a := cfg.Access(ctx, c)
			kind, ok := a.Write[in.Kind]
			if !ok || kind == "" {
				msg := a.Refusal
				if msg == "" {
					msg = "kind=" + in.Kind + " is not writable here"
				}
				return tool.TextResult("memory write: "+msg, true), nil
			}
			e, err := cfg.Store.Add(ctx, Entry{Kind: kind, Content: in.Content, Source: a.Source})
			if err != nil {
				return tool.TextResult("memory write: "+err.Error(), true), nil
			}
			if a.Written != nil {
				a.Written(e)
			}
			return tool.TextResult(fmt.Sprintf("memory %s saved (%s)", e.ID, a.label(e.Kind)), false), nil
		})
	search := tool.Func(tool.Spec{Name: "memory_search", Version: "1", Effect: tool.EffectReadOnly,
		Description: "Search your long-term memory by keyword (or meaning, when the host has embeddings).",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"query":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":50}},"required":["query"],"additionalProperties":false}`)},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			var in struct {
				Query string
				Limit int
			}
			if err := json.Unmarshal(c.Input, &in); err != nil {
				return tool.TextResult("bad input: "+err.Error(), true), nil
			}
			if in.Limit <= 0 {
				in.Limit = 10
			}
			a := cfg.Access(ctx, c)
			// entries the call may not see are dropped: over-fetch, then filter
			hits, err := cfg.Store.Search(ctx, in.Query, in.Limit*4)
			if err != nil {
				return tool.TextResult("memory search: "+err.Error(), true), nil
			}
			var b strings.Builder
			n := 0
			for _, e := range hits {
				if n == in.Limit || a.Visible != nil && !a.Visible(e.Kind) {
					continue
				}
				n++
				fmt.Fprintf(&b, "[%s] (%s, %s) %s\n", e.ID, a.label(e.Kind), e.CreatedAt.Format("2006-01-02"), e.Content)
			}
			if n == 0 {
				return tool.TextResult("no memories matched", false), nil
			}
			return tool.TextResult(strings.TrimRight(b.String(), "\n"), false), nil
		})
	del := tool.Func(tool.Spec{Name: "memory_delete", Version: "1", Effect: cfg.WriteEffect,
		Description: "Delete a memory that is wrong or outdated, by id.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"}},"required":["id"],"additionalProperties":false}`)},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			var in struct{ ID string }
			if err := json.Unmarshal(c.Input, &in); err != nil {
				return tool.TextResult("bad input: "+err.Error(), true), nil
			}
			a := cfg.Access(ctx, c)
			// another agent's or user's entry answers like an unknown id
			// (no oracle)
			all, err := cfg.Store.List(ctx, "")
			if err != nil {
				return tool.TextResult("memory delete: "+err.Error(), true), nil
			}
			if i := slices.IndexFunc(all, func(e Entry) bool { return e.ID == in.ID }); i < 0 || !a.deletable(all[i].Kind) {
				return tool.TextResult("memory delete: memory "+in.ID+" not found", true), nil
			}
			if err := cfg.Store.Delete(ctx, in.ID); err != nil {
				return tool.TextResult("memory delete: "+err.Error(), true), nil
			}
			return tool.TextResult("memory "+in.ID+" deleted", false), nil
		})
	return []tool.Tool{write, search, del}
}

// BlockConfig configures Block.
type BlockConfig struct {
	// Kinds are listed in this order (a kind the store does not keep is
	// skipped), at most PerKind entries each (default 20), until about
	// Budget estimated tokens (default 4096).
	Kinds   []string
	PerKind int
	Budget  int
	Label   func(kind string) string
	// Header / Footer frame the entries inside <memories>.
	Header, Footer string
}

// Block renders the <memories> section of a prompt ("" when empty).
func Block(ctx context.Context, st Store, cfg BlockConfig) (string, error) {
	if cfg.PerKind <= 0 {
		cfg.PerKind = 20
	}
	if cfg.Budget <= 0 {
		cfg.Budget = 4096
	}
	var entries []Entry
	for _, k := range cfg.Kinds {
		es, err := st.List(ctx, k)
		if err != nil {
			if k == KindOrg || IsAgentKind(k) {
				continue // stores without organization / agent entries
			}
			return "", err
		}
		entries = append(entries, es[:min(len(es), cfg.PerKind)]...)
	}
	if len(entries) == 0 {
		return "", nil
	}
	a := Access{Label: cfg.Label}
	var b strings.Builder
	b.WriteString("<memories>\n" + cfg.Header)
	est := 0
	for _, e := range entries {
		line := fmt.Sprintf("- [%s] %s\n", a.label(e.Kind), e.Content)
		n := int(tokens.Text(line))
		if est+n > cfg.Budget {
			break
		}
		est += n
		b.WriteString(line)
	}
	b.WriteString("</memories>" + cfg.Footer)
	return b.String(), nil
}
