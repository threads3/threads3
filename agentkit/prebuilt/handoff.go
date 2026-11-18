package prebuilt

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/i18n"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/tool"
)

// The handoff contract — one for every way an agent passes the
// conversation on (the engine's handoff to another run on the task,
// Handoffs on one thread): the tool the model calls, its arguments, how
// the agents are named in the prompt and what the receiving agent reads.
const HandoffTool = "handoff"

// HandoffArgs is the handoff tool's input.
type HandoffArgs struct {
	Agent   string `json:"agent" desc:"the agent to hand the conversation over to"`
	Message string `json:"message,omitempty" desc:"what the next agent should know or do (optional)"`
}

// HandoffSpec is the handoff tool's spec.
func HandoffSpec() tool.Spec {
	return tool.Spec{Name: HandoffTool, Version: "1", Effect: tool.EffectReadOnly, Idempotent: true,
		Description: "Hand this conversation over to another agent that is better suited; it continues with the full conversation and answers the user from now on. Your turn ends with this call; the agents you may hand off to are listed in your instructions.",
		InputSchema: tool.SchemaOf(HandoffArgs{})}
}

// HandoffPrompt names the agents one may hand off to (lines "name" or
// "name: description").
func HandoffPrompt(agents []string) string {
	return "## Handoffs\nWhen another agent is better suited, hand the conversation over with the handoff tool. Agents you can hand off to:\n- " +
		strings.Join(agents, "\n- ")
}

// HandoffNotice is what the receiving agent reads: who handed over, then
// the message.
func HandoffNotice(from, message string) string {
	text := i18n.Sprintf("[%s handed this conversation over to you]", from)
	if m := strings.TrimSpace(message); m != "" {
		text += "\n" + m
	}
	return text
}

// HandoffAgent is one agent of a handoff group: its prompt, model (nil =
// the agent's) and tools apply while it holds the conversation.
type HandoffAgent struct {
	Name         string
	Description  string
	SystemPrompt string
	Model        model.Model
	Tools        []tool.Tool
}

// activeAgent names the agent holding the conversation ("" = the host
// agent itself).
var activeAgent = kernel.NewChannel[string]("handoff_active")

// ActiveAgent reports which handoff agent holds a thread ("" = the host).
func ActiveAgent(s kernel.State) string { return activeAgent.Get(s) }

// Handoffs lets agents pass the conversation to each other on one thread
// (LangChain's handoffs pattern): every agent gets the handoff tool
// (HandoffSpec); a transfer records the new active agent in the
// thread's state, and from the next model call on its system prompt,
// model and tools are in effect — later turns of the user reach it
// directly. "" (or the host's own name) hands back to the host agent,
// whose own setup and tools are hostTools (nil = every tool not belonging
// to a handoff agent).
func Handoffs(host string, agents ...HandoffAgent) agentkit.Middleware {
	h := &handoffs{host: host, agents: map[string]HandoffAgent{}}
	for _, a := range agents {
		h.agents[a.Name] = a
		h.order = append(h.order, a.Name)
	}
	return h
}

type handoffs struct {
	host   string
	agents map[string]HandoffAgent
	order  []string
}

func (h *handoffs) Name() string                  { return "handoffs" }
func (h *handoffs) Channels() []kernel.ChannelDef { return []kernel.ChannelDef{activeAgent} }

func (h *handoffs) Tools() []tool.Tool {
	out := []tool.Tool{tool.Typed(HandoffSpec(),
		func(ctx context.Context, _ tool.Call, a HandoffArgs) (tool.Result, error) {
			to := a.Agent
			if to == h.host {
				to = ""
			}
			if _, ok := h.agents[to]; to != "" && !ok {
				return tool.TextResult(fmt.Sprintf("unknown agent %q; available: %s", a.Agent, strings.Join(h.names(), ", ")), true), nil
			}
			from := h.host
			if st, ok := agentkit.ToolState(ctx); ok && activeAgent.Get(st) != "" {
				from = activeAgent.Get(st)
			}
			agentkit.ToolWrites(ctx, activeAgent.Set(to))
			return tool.TextResult(HandoffNotice(from, a.Message), false), nil
		})}
	// the agents' tools join the agent so their calls can run; the active
	// agent's are the only ones offered (WrapModelCall) and callable
	for _, n := range h.order {
		for _, t := range h.agents[n].Tools {
			if !slices.ContainsFunc(out, func(x tool.Tool) bool { return x.Spec().Name == t.Spec().Name }) {
				out = append(out, t)
			}
		}
	}
	return out
}

func (h *handoffs) names() []string {
	return append([]string{h.host}, h.order...)
}

// usable reports whether tool name may be used while active holds the
// conversation: the transfer tool, the active agent's own tools, and for
// the host every tool no handoff agent owns.
func (h *handoffs) usable(active, name string) bool {
	if name == HandoffTool {
		return true
	}
	if a, ok := h.agents[active]; ok {
		return slices.ContainsFunc(a.Tools, func(t tool.Tool) bool { return t.Spec().Name == name })
	}
	for _, a := range h.agents {
		if slices.ContainsFunc(a.Tools, func(t tool.Tool) bool { return t.Spec().Name == name }) {
			return false
		}
	}
	return true
}

func (h *handoffs) WrapModelCall(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
	active := activeAgent.Get(r.State)
	cp := *r
	if a, ok := h.agents[active]; ok {
		cp.System = a.SystemPrompt
		if a.Model != nil {
			cp.Model = a.Model
		}
	}
	cp.Tools = slices.DeleteFunc(slices.Clone(r.Tools), func(t tool.Tool) bool { return !h.usable(active, t.Spec().Name) })
	var others []string
	for _, n := range h.names() {
		if n != h.host && n == active || n == h.host && active == "" {
			continue
		}
		d := ""
		if a, ok := h.agents[n]; ok && a.Description != "" {
			d = ": " + a.Description
		}
		others = append(others, n+d)
	}
	cp.System += "\n\n" + HandoffPrompt(others)
	return next(ctx, &cp)
}

// WrapToolCall refuses tools of an agent that does not hold the
// conversation.
func (h *handoffs) WrapToolCall(ctx context.Context, c *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
	if !h.usable(activeAgent.Get(c.State), c.Name) {
		return tool.TextResult(fmt.Sprintf("tool %q belongs to another agent; transfer the conversation first", c.Name), true), nil
	}
	return next(ctx, c)
}
