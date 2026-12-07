package deep

import (
	"context"
	"slices"
	"strings"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/memory"
	"github.com/threads3/threads3/tool"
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
func LongTermMemory(cfg LongTermMemoryConfig) agent.Middleware {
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
	if rt := agent.RuntimeOf(ctx); rt != nil && rt.Agent != "" {
		out[memory.AgentKind(rt.Agent)] = MemoryAgent
	}
	if m.cfg.User != nil {
		if u := m.cfg.User(ctx); u != "" {
			out[memory.PrincipalKind(u)] = MemoryUser
		}
	}
	return out
}

// access is the call's view: its own agent and user entries plus the
// organization's rules (read-only).
func (m *longTerm) access(ctx context.Context, c tool.Call) memory.Access {
	kinds := m.kinds(ctx)
	a := memory.Access{Source: c.RunID, Write: map[string]string{},
		Visible: func(k string) bool { _, ok := kinds[k]; return ok },
		Label:   func(k string) string { return kinds[k] }}
	for k, scope := range kinds {
		if scope != MemoryOrg && slices.Contains(m.cfg.Writable, scope) {
			a.Write[scope] = k
		}
	}
	return a
}

// WrapModel adds the visible memories to the request's system prompt.
func (m *longTerm) WrapModel(next agent.ModelHandler) agent.ModelHandler {
	return func(ctx context.Context, r *agent.ModelRequest) (*agent.ModelResponse, error) {
		kinds := m.kinds(ctx)
		order := []string{memory.KindOrg}
		for _, scope := range []string{MemoryAgent, MemoryUser} {
			for k, s := range kinds {
				if s == scope {
					order = append(order, k)
				}
			}
		}
		block, err := memory.Block(ctx, m.cfg.Store, memory.BlockConfig{Kinds: order, PerKind: m.cfg.Limit,
			Label:  func(k string) string { return kinds[k] },
			Footer: "\nThese are durable notes from earlier conversations; org entries are rules. Save new lasting facts with memory_write."})
		if err != nil || block == "" {
			return next(ctx, r)
		}
		cp := *r
		cp.System = strings.TrimSpace(r.System + "\n\n" + block)
		return next(ctx, &cp)
	}
}

func (m *longTerm) Tools() []tool.Tool {
	return memory.AccessTools(memory.ToolsConfig{Store: m.cfg.Store, Kinds: []string{MemoryAgent, MemoryUser},
		Help: "kind=agent (default): for every user of this agent; kind=user: about the current user.", Access: m.access})
}

var (
	_ agent.ModelWrapper = (*longTerm)(nil)
	_ agent.ToolProvider = (*longTerm)(nil)
)
