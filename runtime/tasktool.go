package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/sandbox"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// subagentInstructions is the system prompt for the derived "general"
// sub-agent.
const subagentInstructions = `You are a sub-agent completing a delegated task. Work autonomously; the parent agent only sees your final message, so end with a concise, complete report of what you did and found.`

// taskTool is the runtime-provided sub-agent spawner. It is always
// registered but only exposed to definitions that list "task". The
// child run is submitted with the parent's scope, recorded via
// parent_run_id/parent_call_id, and awaited with WaitTerminal.
//
// Idempotency: the child's task id and request id derive from the
// call id, so a crash/re-open re-dispatch of the same call attaches to
// the same child run instead of creating a duplicate.
func (e *Engine) taskTool() tool.Tool {
	return tool.Func(tool.Spec{
		Name: "task", Version: "1",
		Effect:     tool.EffectReadOnly,
		Idempotent: true,
		// No runtime timeout: the child run's own budget bounds the wait.
		Timeout: tool.NoTimeout,
		Description: "Spawn a sub-agent for an independent, well-scoped " +
			"task (e.g. a parallel investigation). The child runs with " +
			"its own durable run; you get its final report back.",
		InputSchema: json.RawMessage(`{
			"type":"object",
			"properties":{
				"description":{"type":"string",
					"description":"3-10 word task summary shown to the user"},
				"prompt":{"type":"string",
					"description":"Complete instructions for the sub-agent"},
				"agent":{"type":"string",
					"description":"Sub-agent name; \"general\" when omitted"}
			},
			"required":["description","prompt"],
			"additionalProperties":false
		}`),
	}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var a struct {
			Description string `json:"description"`
			Prompt      string `json:"prompt"`
			Agent       string `json:"agent"`
		}
		if err := json.Unmarshal(c.Input, &a); err != nil {
			return tool.TextResult("bad input: "+err.Error(), true), nil
		}
		if words := len(strings.Fields(a.Description)); words < 3 || words > 10 {
			return tool.TextResult(
				fmt.Sprintf("description must be 3-10 words (got %d)", words),
				true), nil
		}
		if strings.TrimSpace(a.Prompt) == "" {
			return tool.TextResult("prompt required", true), nil
		}
		if a.Agent == "" {
			a.Agent = "general"
		}

		// Depth check: the parent's chain length is its depth; the
		// child would sit one level deeper.
		depth, err := e.runDepth(c.Scope, c.RunID)
		if err != nil {
			return tool.TextResult("depth check: "+err.Error(), true), nil
		}
		if depth+1 > e.cfg.MaxSubagentDepth {
			return tool.TextResult(fmt.Sprintf(
				"sub-agent depth limit %d reached", e.cfg.MaxSubagentDepth),
				true), nil
		}

		// Resolve and tighten the child definition.
		parent, err := e.runDefinition(c.Scope, c.RunID)
		if err != nil {
			return tool.TextResult("parent definition: "+err.Error(), true), nil
		}
		child, err := e.childDefinition(c.Scope, a.Agent, parent)
		if err != nil {
			return tool.TextResult(err.Error(), true), nil
		}

		// Deterministic child identity for idempotent re-dispatch.
		sum := sha256.Sum256([]byte(c.CallID))
		taskID := "task_" + hex.EncodeToString(sum[:])[:16]
		ref, err := e.Submit(WithScope(context.Background(), c.Scope),
			SubmitRequest{
				RequestID:    "task:" + c.CallID,
				TaskID:       taskID,
				Definition:   child,
				Input:        TextInput(a.Prompt),
				ParentRunID:  c.RunID,
				ParentCallID: c.CallID,
			})
		if err != nil {
			return tool.TextResult("spawn sub-agent: "+err.Error(), true), nil
		}
		if c.Emit != nil {
			c.Emit(schema.EventChildStarted, childStartedData{
				CallID: c.CallID, ChildRunID: ref.RunID,
				ChildTaskID: ref.TaskID, Agent: a.Agent,
				Description: a.Description,
			})
		}
		e.notify()

		view, err := e.WaitTerminal(WithScope(ctx, c.Scope), ref.RunID)
		if err != nil {
			return tool.TextResult("waiting for sub-agent: "+err.Error(), true), nil
		}
		if c.Emit != nil {
			c.Emit(schema.EventChildCompleted, childCompletedData{
				CallID: c.CallID, ChildRunID: ref.RunID,
				Status: view.Record.Status,
			})
		}
		var res tool.Result
		res.Usage = &view.Record.Usage
		if view.Record.Status != store.RunSucceeded {
			msg := "sub-agent ended with status " + view.Record.Status
			if view.Record.Error != nil {
				msg += ": " + view.Record.Error.Message
			}
			res.Content = []schema.Block{{Type: schema.BlockText, Text: msg}}
			res.IsError = true
			return res, nil
		}
		if view.Record.Result == "" {
			view.Record.Result = "(sub-agent finished without a final message)"
		}
		res.Content = []schema.Block{{Type: schema.BlockText,
			Text: view.Record.Result}}
		return res, nil
	})
}

// runDepth counts a run's ancestor chain length (0 for a root run).
func (e *Engine) runDepth(scope, runID string) (int, error) {
	depth := 0
	cur := runID
	for i := 0; i < 64; i++ { // chain cap: cycles cannot form, bound anyway
		var run store.RunRecord
		err := e.readTx(context.Background(), func(tx store.Tx) error {
			var gerr error
			run, gerr = tx.Runs().Get(context.Background(), scope, cur)
			return gerr
		})
		if err != nil {
			return depth, err
		}
		if run.ParentRunID == "" {
			return depth, nil
		}
		depth++
		cur = run.ParentRunID
	}
	return depth, fmt.Errorf("ancestor chain too long")
}

// runDefinition loads a run's stored definition.
func (e *Engine) runDefinition(scope, runID string) (agent.Definition, error) {
	var def agent.Definition
	err := e.readTx(context.Background(), func(tx store.Tx) error {
		run, gerr := tx.Runs().Get(context.Background(), scope, runID)
		if gerr != nil {
			return gerr
		}
		def = run.Definition
		return nil
	})
	return def, err
}

// childDefinition resolves the sub-agent definition and tightens it
// against the parent's: the policy mode and sandbox can only get more
// restrictive, rules union, network stays off unless both allow it, the
// tool set is the intersection, and the child inherits the parent's
// budget.
func (e *Engine) childDefinition(scope, name string, parent agent.Definition) (agent.Definition, error) {
	var child agent.Definition
	if len(parent.SubAgents) > 0 {
		return e.allowlistedChild(scope, name, parent)
	}
	if name == "general" {
		if named, ok := e.cfg.SubAgents[name]; ok {
			child = named
		} else {
			// Derived from the parent: same tools minus `task`, generic
			// sub-agent instructions.
			child = parent
			child.Name = "general"
			child.Instructions = subagentInstructions
			child.Tools = removeName(child.Tools, "task")
		}
	} else {
		named, ok := e.cfg.SubAgents[name]
		if !ok {
			return child, fmt.Errorf("unknown sub-agent %q", name)
		}
		child = named
	}

	child.Policy = policy.Stricter(parent.Policy, child.Policy)
	child.Sandbox = sandbox.Stricter(parent.Sandbox, child.Sandbox)
	child.SandboxNetwork = child.SandboxNetwork && parent.SandboxNetwork
	child.Tools = intersect(child.Tools, parent.Tools)
	// The child inherits the parent's budget; unspecified model/output
	// settings also fall back to the parent.
	child.Budget = parent.Budget
	if child.Model == "" {
		child.Model = parent.Model
	}
	if child.MaxOutputTokens == 0 {
		child.MaxOutputTokens = parent.MaxOutputTokens
	}
	if child.Thinking == nil {
		child.Thinking = parent.Thinking
	}
	// A child acts on the same machine and in the same directory as its parent.
	child.Environment = parent.Environment
	child.Workdir = parent.Workdir
	return child, nil
}

// allowlistedChild resolves a collaborator named by the parent's
// SubAgents allowlist. Its tool set is its own (configured by the same
// owner, not chosen by the parent's model); approval mode and sandbox can
// still only tighten, network needs both sides, and the budget is the
// parent's.
func (e *Engine) allowlistedChild(scope, name string, parent agent.Definition) (agent.Definition, error) {
	allowed := false
	for _, n := range parent.SubAgents {
		if n == name {
			allowed = true
		}
	}
	if !allowed {
		return agent.Definition{}, fmt.Errorf("sub-agent %q is not allowed here (allowed: %s)",
			name, strings.Join(parent.SubAgents, ", "))
	}
	child, ok := e.cfg.SubAgents[name]
	if !ok && e.cfg.SubAgentSource != nil {
		child, ok = e.cfg.SubAgentSource(scope, name)
	}
	if !ok {
		if name != "general" {
			return agent.Definition{}, fmt.Errorf("unknown sub-agent %q", name)
		}
		child = parent
		child.Name = "general"
		child.Instructions = subagentInstructions
		child.Tools = removeName(child.Tools, "task")
		child.SubAgents = nil
	}
	child.Policy = policy.Stricter(parent.Policy, child.Policy)
	child.Sandbox = sandbox.Stricter(parent.Sandbox, child.Sandbox)
	child.SandboxNetwork = child.SandboxNetwork && parent.SandboxNetwork
	child.Budget = parent.Budget
	if child.Model == "" {
		child.Model = parent.Model
	}
	if child.MaxOutputTokens == 0 {
		child.MaxOutputTokens = parent.MaxOutputTokens
	}
	if child.Thinking == nil {
		child.Thinking = parent.Thinking
	}
	child.Environment = parent.Environment
	child.Workdir = parent.Workdir
	return child, nil
}

func removeName(in []string, name string) []string {
	var out []string
	for _, n := range in {
		if n != name {
			out = append(out, n)
		}
	}
	return out
}

func intersect(a, b []string) []string {
	set := map[string]bool{}
	for _, n := range b {
		set[n] = true
	}
	var out []string
	for _, n := range a {
		if set[n] {
			out = append(out, n)
		}
	}
	return out
}
