package team

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

type handoffData struct {
	To     string `json:"to"`
	Reason string `json:"reason,omitempty"`
	Policy string `json:"policy,omitempty"`
}

var handoffEntry = log.Register[handoffData]("team.handoff", func(d handoffData) error {
	if strings.TrimSpace(d.To) == "" {
		return errors.New("empty target agent")
	}
	return nil
})

// HistoryPolicy rewrites the model-visible same-thread history at the moment
// a transfer commits. It receives the active branch before the transfer and
// returns log entries (normally context edits or a compaction) to append
// atomically with the handoff.
type HistoryPolicy func(entries []log.Entry) []log.Entry

// FullHistory keeps the complete conversation visible to the target agent.
func FullHistory() HistoryPolicy {
	return func([]log.Entry) []log.Entry { return nil }
}

// SummaryHistory replaces history before the transfer with summary.
func SummaryHistory(summary string) HistoryPolicy {
	return func(entries []log.Entry) []log.Entry {
		if len(entries) == 0 {
			return nil
		}
		return []log.Entry{log.Compaction.MustNew(log.CompactionData{Summary: summary, FirstKept: entries[len(entries)-1].ID})}
	}
}

// LastNHistory keeps the latest n complete user-initiated rounds plus the
// transfer exchange itself. Earlier conversation entries stay immutable in
// the log but are omitted from the model-visible view. Keeping whole rounds
// and the transfer exchange prevents orphaned tool_use/tool_result pairs.
func LastNHistory(n int) HistoryPolicy {
	if n < 0 {
		n = 0
	}
	return func(entries []log.Entry) []log.Entry {
		return lastNEntries(entries, n)
	}
}

func lastNEntries(entries []log.Entry, n int) []log.Entry {
	var messages []int
	for i, e := range entries {
		if log.Message.Is(e) {
			messages = append(messages, i)
		}
	}
	if len(messages) == 0 {
		return nil
	}
	keep := map[string]bool{entries[messages[len(messages)-1]].ID: true}
	groups := make([][]int, 0)
	current := []int{}
	for _, idx := range messages {
		if idx == messages[len(messages)-1] {
			break
		}
		m, err := log.Message.Decode(entries[idx])
		if err != nil {
			continue
		}
		if m.Role == schema.RoleUser && !hasToolResult(m) && len(current) != 0 {
			groups = append(groups, current)
			current = nil
		}
		current = append(current, idx)
	}
	if len(current) != 0 {
		groups = append(groups, current)
	}
	if len(groups) != 0 {
		// The final group is the transfer round itself and is always kept so
		// its tool exchange remains paired. The limit applies to completed
		// rounds before that transfer round.
		transferRound := groups[len(groups)-1]
		completed := groups[:len(groups)-1]
		if len(completed) > n {
			completed = completed[len(completed)-n:]
		}
		for _, group := range append(completed, transferRound) {
			for _, idx := range group {
				keep[entries[idx].ID] = true
			}
		}
	}
	var out []log.Entry
	for _, idx := range messages {
		if !keep[entries[idx].ID] {
			out = append(out, log.ContextEdit.MustNew(log.ContextEditData{Target: entries[idx].ID, Omit: true}))
		}
	}
	return out
}

func hasToolResult(m schema.Message) bool {
	for _, b := range m.Content {
		if b.Type == schema.BlockToolResult {
			return true
		}
	}
	return false
}

// CustomHistory installs fn as the transfer rewrite. fn must be deterministic
// because it is part of a durable tool execution.
func CustomHistory(fn func([]log.Entry) []log.Entry) HistoryPolicy {
	if fn == nil {
		return FullHistory()
	}
	return HistoryPolicy(fn)
}

type transferInput struct {
	Reason string `json:"reason,omitempty"`
}

// Transfer returns a tool that hands future control of the same thread to
// another agent. The handoff and history rewrite commit atomically with the
// tool outcome. Cross-thread handoff is deliberately not represented; use
// AgentTool for isolated child-thread delegation.
func Transfer(to string, policy HistoryPolicy) tool.Tool {
	if policy == nil {
		policy = FullHistory()
	}
	return tool.Func(tool.Spec{
		Name: "transfer_to_" + strings.NewReplacer("-", "_", " ", "_").Replace(to), Version: "1", Description: "Transfer control of this conversation to the " + to + " agent.",
		Effect:     tool.EffectExternalWrite,
		Idempotent: true, PreserveSecretTemplates: true,
		InputSchema: json.RawMessage(`{"type":"object","properties":{"reason":{"type":"string"}},"additionalProperties":false}`),
	}, func(ctx context.Context, call tool.Call) (tool.Result, error) {
		var in transferInput
		rawInput := call.Input
		if len(rawInput) == 0 {
			rawInput = json.RawMessage(`{}`)
		}
		if err := json.Unmarshal(rawInput, &in); err != nil {
			return tool.Result{}, err
		}
		rt := agent.RuntimeOf(ctx)
		if rt == nil {
			return tool.Result{}, errors.New("team: transfer outside an agent runtime")
		}
		entries := append([]log.Entry(nil), policy(rt.Entries)...)
		h, err := handoffEntry.New(handoffData{To: to, Reason: in.Reason, Policy: policyName(entries)})
		if err != nil {
			return tool.Result{}, err
		}
		entries = append(entries, h)
		for i := range entries {
			entries[i].Data = append(json.RawMessage(nil), entries[i].Data...)
		}
		if err := agent.WriteEntries(ctx, entries...); err != nil {
			return tool.Result{}, err
		}
		res := tool.TextResult("control transferred to "+to+"; end your answer now", false)
		res.EndTurn = true
		return res, nil
	})
}

func policyName(entries []log.Entry) string {
	switch {
	case len(entries) == 0:
		return "full"
	case len(entries) == 1 && entries[0].Type == log.Compaction.Name():
		return "summary"
	default:
		return "custom"
	}
}

// Router routes one durable conversation thread to the latest handoff target.
// All agents must use the same thread store. A Router is the control-plane
// piece of Transfer: invoke it instead of invoking one agent directly.
type Router struct {
	initial string
	agents  map[string]*agent.Agent
}

// NewRouter constructs a router whose initial target is initial. The agents
// map must contain initial and every Transfer target used on the thread.
func NewRouter(initial string, agents map[string]*agent.Agent) (*Router, error) {
	if initial == "" {
		return nil, errors.New("team: empty initial agent")
	}
	if len(agents) == 0 || agents[initial] == nil {
		return nil, fmt.Errorf("team: initial agent %q is not registered", initial)
	}
	cp := make(map[string]*agent.Agent, len(agents))
	for name, a := range agents {
		if a == nil {
			return nil, fmt.Errorf("team: nil agent %q", name)
		}
		cp[name] = a
	}
	return &Router{initial: initial, agents: cp}, nil
}

// Target returns the current target after replaying handoff entries.
func (r *Router) Target(ctx context.Context, thread string) (string, error) {
	target := r.initial
	entries, err := r.agents[r.initial].Entries(ctx, thread)
	if err != nil {
		if errors.Is(err, log.ErrNotFound) {
			return target, nil
		}
		return "", err
	}
	for _, e := range entries {
		if !handoffEntry.Is(e) {
			continue
		}
		d, err := handoffEntry.Decode(e)
		if err != nil {
			return "", err
		}
		target = d.To
	}
	if r.agents[target] == nil {
		return "", fmt.Errorf("team: handoff target %q is not registered", target)
	}
	return target, nil
}

// Invoke routes input to the current target agent on the same thread.
func (r *Router) Invoke(ctx context.Context, thread string, in agent.Input) (*agent.Result, error) {
	target, err := r.Target(ctx, thread)
	if err != nil {
		return nil, err
	}
	{
		entries, err := r.agents[r.initial].Entries(ctx, thread)
		if err != nil && !errors.Is(err, log.ErrNotFound) {
			return nil, err
		}
		latestHandoff := -1
		systemAfter := false
		for i, e := range entries {
			if handoffEntry.Is(e) {
				latestHandoff = i
				systemAfter = false
			}
			if latestHandoff >= 0 && i > latestHandoff && log.System.Is(e) {
				systemAfter = true
			}
		}
		if latestHandoff >= 0 && !systemAfter {
			initialEntries, err := r.agents[target].InitialEntries()
			if err != nil {
				return nil, err
			}
			in.Entries = append(append([]log.Entry(nil), initialEntries...), in.Entries...)
		}
	}
	return r.agents[target].Invoke(ctx, thread, in)
}

// Run starts a new routed thread with a text prompt.
func (r *Router) Run(ctx context.Context, prompt string) (*agent.Result, error) {
	return r.Invoke(ctx, "", agent.Prompt(prompt))
}

// Agents returns the registered names in deterministic order.
func (r *Router) Agents() []string {
	out := make([]string, 0, len(r.agents))
	for name := range r.agents {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}
