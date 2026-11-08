package deep

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/memory"
	"github.com/threads3/framework/tool"
)

// Memory scopes (Deep Agents' scoped memory).
const (
	MemoryAgent = "agent" // the agent's own notes, shared by its users
	MemoryUser  = "user"  // one user's notes (LongTermMemoryConfig.User)
	MemoryOrg   = "org"   // organization rules: read-only to agents
)

// LongTermMemoryConfig configures LongTermMemory.
type LongTermMemoryConfig struct {
	// Store keeps the entries (memory.Router, ProjectStore, Semantic, ...).
	Store memory.Store
	// User names the end user of a call (e.g. from the runtime context);
	// "" = no user scope for that call.
	User func(ctx context.Context) string
	// Writable scopes (default agent and user); org is never writable.
	Writable []string
	// Limit caps the entries injected into the prompt (default 30).
	Limit int
}

// LongTermMemory gives the agent durable memory across threads: the
// memory_write / memory_search / memory_delete tools over the agent,
// user and organization scopes, and the visible entries (org first, then
// the agent's, then the user's) in a <memories> section of each model
// request. Entries of other agents and other users are never visible.
func LongTermMemory(cfg LongTermMemoryConfig) agentkit.Middleware {
	if cfg.Writable == nil {
		cfg.Writable = []string{MemoryAgent, MemoryUser}
	}
	if cfg.Limit <= 0 {
		cfg.Limit = 30
	}
	return &longTerm{cfg: cfg}
}

type longTerm struct{ cfg LongTermMemoryConfig }

func (*longTerm) Name() string { return "long_term_memory" }

// kinds are the store kinds visible to the call: org, agent, user.
func (m *longTerm) kinds(ctx context.Context) map[string]string {
	out := map[string]string{memory.KindOrg: MemoryOrg}
	if rt := agentkit.RuntimeOf(ctx); rt != nil && rt.Agent != "" {
		out[memory.AgentKind(rt.Agent)] = MemoryAgent
	}
	if m.cfg.User != nil {
		if u := m.cfg.User(ctx); u != "" {
			out[memory.PrincipalKind(u)] = MemoryUser
		}
	}
	return out
}

// kindOf is the store kind of scope for the call ("" = unavailable).
func (m *longTerm) kindOf(ctx context.Context, scope string) string {
	for k, s := range m.kinds(ctx) {
		if s == scope {
			return k
		}
	}
	return ""
}

func (m *longTerm) visible(ctx context.Context) ([]memory.Entry, error) {
	var out []memory.Entry
	order := []string{MemoryOrg, MemoryAgent, MemoryUser}
	for _, scope := range order {
		k := m.kindOf(ctx, scope)
		if k == "" {
			continue
		}
		es, err := m.cfg.Store.List(ctx, k)
		if err != nil {
			if scope == MemoryOrg {
				continue // a store without organization memory
			}
			return nil, err
		}
		out = append(out, es...)
	}
	return out, nil
}

// WrapModelCall adds the visible memories to the request's system prompt.
func (m *longTerm) WrapModelCall(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
	es, err := m.visible(ctx)
	if err != nil || len(es) == 0 {
		return next(ctx, r)
	}
	kinds := m.kinds(ctx)
	var b strings.Builder
	b.WriteString("<memories>\n")
	for i, e := range es {
		if i == m.cfg.Limit {
			break
		}
		fmt.Fprintf(&b, "- [%s] %s\n", kinds[e.Kind], e.Content)
	}
	b.WriteString("</memories>\nThese are durable notes from earlier conversations; org entries are rules. Save new lasting facts with memory_write.")
	cp := *r
	cp.System = strings.TrimSpace(r.System + "\n\n" + b.String())
	return next(ctx, &cp)
}

func (m *longTerm) Tools() []tool.Tool {
	type writeIn struct {
		Content string `json:"content" desc:"one lasting fact or preference, self-contained"`
		Scope   string `json:"scope,omitempty" enum:"agent,user" desc:"agent (default): for every user of this agent; user: about the current user"`
	}
	type searchIn struct {
		Query string `json:"query"`
	}
	type deleteIn struct {
		ID string `json:"id"`
	}
	return []tool.Tool{
		tool.Typed(tool.Spec{Name: "memory_write", Version: "1", Effect: tool.EffectExternalWrite, Description: "Save a durable memory that later conversations will see."},
			func(ctx context.Context, c tool.Call, in writeIn) (tool.Result, error) {
				scope := in.Scope
				if scope == "" {
					scope = MemoryAgent
				}
				k := m.kindOf(ctx, scope)
				if k == "" || scope == MemoryOrg || !slices.Contains(m.cfg.Writable, scope) {
					return tool.TextResult("memory scope "+scope+" is not writable here", true), nil
				}
				e, err := m.cfg.Store.Add(ctx, memory.Entry{Kind: k, Content: in.Content, Source: c.RunID})
				if err != nil {
					return tool.TextResult("memory_write: "+err.Error(), true), nil
				}
				return tool.TextResult("saved memory "+e.ID, false), nil
			}),
		tool.Typed(tool.Spec{Name: "memory_search", Version: "1", Effect: tool.EffectReadOnly, Description: "Search durable memories."},
			func(ctx context.Context, _ tool.Call, in searchIn) (tool.Result, error) {
				kinds := m.kinds(ctx)
				hits, err := m.cfg.Store.Search(ctx, in.Query, 50)
				if err != nil {
					return tool.TextResult("memory_search: "+err.Error(), true), nil
				}
				var lines []string
				for _, e := range hits {
					if s, ok := kinds[e.Kind]; ok && len(lines) < 10 {
						lines = append(lines, fmt.Sprintf("%s [%s] %s", e.ID, s, e.Content))
					}
				}
				if len(lines) == 0 {
					return tool.TextResult("no memories found", false), nil
				}
				return tool.TextResult(strings.Join(lines, "\n"), false), nil
			}),
		tool.Typed(tool.Spec{Name: "memory_delete", Version: "1", Effect: tool.EffectExternalWrite, Description: "Delete a memory that is wrong or outdated."},
			func(ctx context.Context, _ tool.Call, in deleteIn) (tool.Result, error) {
				kinds := m.kinds(ctx)
				var found *memory.Entry
				for k, s := range kinds {
					if s == MemoryOrg {
						continue
					}
					es, _ := m.cfg.Store.List(ctx, k)
					for i := range es {
						if es[i].ID == in.ID {
							found = &es[i]
						}
					}
				}
				if found == nil {
					return tool.TextResult("memory "+in.ID+" not found", true), nil
				}
				if err := m.cfg.Store.Delete(ctx, in.ID); err != nil {
					return tool.TextResult("memory_delete: "+err.Error(), true), nil
				}
				return tool.TextResult("deleted memory "+in.ID, false), nil
			}),
	}
}

var (
	_ agentkit.WrapModelCallHook = (*longTerm)(nil)
	_ agentkit.ToolProvider      = (*longTerm)(nil)
)
