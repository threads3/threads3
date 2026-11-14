package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/internal/id"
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
					"description":"Sub-agent name; \"general\" when omitted"},
				"mode":{"type":"string","enum":["isolated","fork"],
					"description":"isolated (default) sends only prompt; fork copies this conversation's active context snapshot into the sub-agent"},
				"run_in_background":{"type":"boolean",
					"description":"Start the sub-agent in the background and return its run_id immediately; check, wait on, or message it with task_output"},
				"response_schema":{"type":"object",
					"description":"Optional JSON Schema the sub-agent's final output must conform to"}
			},
			"required":["description","prompt"],
			"additionalProperties":false
		}`),
	}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var a taskArgs
		if err := json.Unmarshal(c.Input, &a); err != nil {
			return tool.TextResult("bad input: "+err.Error(), true), nil
		}
		ref, bad := e.spawnTask(c, a, c.CallID)
		if bad != nil {
			return *bad, nil
		}
		if a.RunInBackground {
			return tool.TextResult(fmt.Sprintf(
				"sub-agent started in background (run_id: %s, task_id: %s) — call task_output with run_id %q to check status, wait for completion, or send a follow-up message.",
				ref.RunID, ref.TaskID, ref.RunID), false), nil
		}
		return e.awaitTask(ctx, c, ref.RunID), nil
	})
}

// taskArgs is the task tool's input (also task() in js_eval).
type taskArgs struct {
	Description     string          `json:"description"`
	Prompt          string          `json:"prompt"`
	Agent           string          `json:"agent"`
	Mode            string          `json:"mode"`
	RunInBackground bool            `json:"run_in_background"`
	ResponseSchema  json.RawMessage `json:"response_schema"`
}

// spawnTask validates a, resolves and tightens the child definition and
// submits the child run. key fixes the child's identity (task and request
// id), so a re-dispatch with the same key attaches to the same child.
func (e *Engine) spawnTask(c tool.Call, a taskArgs, key string) (RunRef, *tool.Result) {
	fail := func(msg string) (RunRef, *tool.Result) { r := tool.TextResult(msg, true); return RunRef{}, &r }
	if words := len(strings.Fields(a.Description)); words < 3 || words > 10 {
		return fail(fmt.Sprintf("description must be 3-10 words (got %d)", words))
	}
	if strings.TrimSpace(a.Prompt) == "" {
		return fail("prompt required")
	}
	if a.Agent == "" {
		a.Agent = "general"
	}

	// Depth check: the parent's chain length is its depth; the
	// child would sit one level deeper.
	depth, err := e.runDepth(c.Scope, c.RunID)
	if err != nil {
		return fail("depth check: " + err.Error())
	}
	if depth+1 > e.cfg.MaxSubagentDepth {
		return fail(fmt.Sprintf("sub-agent depth limit %d reached", e.cfg.MaxSubagentDepth))
	}

	// Resolve and tighten the child definition.
	parent, err := e.runDefinition(c.Scope, c.RunID)
	if err != nil {
		return fail("parent definition: " + err.Error())
	}
	child, err := e.childDefinition(c.Scope, a.Agent, parent)
	if err != nil {
		return fail(err.Error())
	}
	if len(a.ResponseSchema) > 0 {
		child.Output = &agent.OutputSpec{Schema: a.ResponseSchema}
	}

	inputBlocks := TextInput(a.Prompt)
	if a.Mode == "fork" {
		if ctxSnap := e.forkContextBlock(c.Scope, c.RunID); ctxSnap != "" {
			inputBlocks = append([]schema.Block{{Type: schema.BlockText, Text: ctxSnap}}, inputBlocks...)
		}
	}

	// Deterministic child identity for idempotent re-dispatch.
	sum := sha256.Sum256([]byte(key))
	taskID := "task_" + hex.EncodeToString(sum[:])[:16]
	ref, err := e.Submit(WithScope(context.Background(), c.Scope),
		SubmitRequest{
			RequestID:    "task:" + key,
			TaskID:       taskID,
			Definition:   child,
			Input:        inputBlocks,
			ParentRunID:  c.RunID,
			ParentCallID: c.CallID,
		})
	if err != nil {
		return fail("spawn sub-agent: " + err.Error())
	}
	if c.Emit != nil {
		c.Emit(schema.EventChildStarted, childStartedData{
			CallID: c.CallID, ChildRunID: ref.RunID,
			ChildTaskID: ref.TaskID, Agent: a.Agent,
			Description: a.Description,
		})
	}
	e.notify()
	return ref, nil
}

// awaitTask waits for a child run and renders its outcome as the task
// tool's result (usage carried for the parent's budget).
func (e *Engine) awaitTask(ctx context.Context, c tool.Call, runID string) tool.Result {
	view, err := e.WaitTerminal(WithScope(ctx, c.Scope), runID)
	if err != nil {
		return tool.TextResult("waiting for sub-agent: "+err.Error(), true)
	}
	if c.Emit != nil {
		c.Emit(schema.EventChildCompleted, childCompletedData{
			CallID: c.CallID, ChildRunID: runID,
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
		return res
	}
	outText := view.Record.Result
	if len(view.Record.Output) > 0 {
		// canonical form: stores may re-render JSON (Postgres jsonb)
		outText = string(canonJSON(view.Record.Output))
	}
	if outText == "" {
		outText = "(sub-agent finished without a final message)"
	}
	res.Content = []schema.Block{{Type: schema.BlockText,
		Text: outText}}
	return res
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
	child, err := e.resolveChild(scope, name, parent)
	if err == nil && e.cfg.InheritDefinition != nil {
		child = e.cfg.InheritDefinition(parent, child)
	}
	return child, err
}

func (e *Engine) resolveChild(scope, name string, parent agent.Definition) (agent.Definition, error) {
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
			child.Instructions = prompt(e.cfg.Prompts.SubAgent, subagentInstructions)
			child.Tools = removeName(child.Tools, "task")
		}
	} else {
		named, ok := e.cfg.SubAgents[name]
		if !ok {
			return child, fmt.Errorf("unknown sub-agent %q", name)
		}
		child = named
	}

	return tightenChild(parent, child, true), nil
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
		child.Instructions = prompt(e.cfg.Prompts.SubAgent, subagentInstructions)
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
	if child.Temperature == nil && child.TopP == nil {
		child.Temperature, child.TopP = parent.Temperature, parent.TopP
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

// forkContextBlock renders a snapshot of the parent run's active conversation
// history so a mode:"fork" sub-agent inherits the parent's context.
func (e *Engine) forkContextBlock(scope, runID string) string {
	var run store.RunRecord
	var msgs []store.MessageRecord
	if err := e.readTx(context.Background(), func(tx store.Tx) error {
		var err error
		if run, err = tx.Runs().Get(context.Background(), scope, runID); err != nil {
			return err
		}
		msgs, err = e.msgs(tx).List(context.Background(), scope, runID)
		return err
	}); err != nil {
		return ""
	}
	var active []schema.Message
	for _, mr := range msgs {
		if mr.Seq >= run.ContextStartSeq {
			active = append(active, mr.Message)
		}
	}
	if len(active) == 0 {
		return ""
	}
	body := renderCompactedTranscript(active)
	if len(body) > 32*1024 {
		body = body[len(body)-32*1024:]
	}
	return "<forked_context>\n" + strings.TrimSpace(body) + "\n</forked_context>"
}

// taskOutputTool checks on, awaits, or sends a follow-up message to a
// sub-agent spawned by the current run (Deep Agents async_subagents).
func (e *Engine) taskOutputTool() tool.Tool {
	return tool.Func(tool.Spec{
		Name: "task_output", Version: "1",
		Effect:      tool.EffectReadOnly,
		Idempotent:  true,
		Timeout:     tool.NoTimeout,
		Description: "Check status, wait for completion, send a follow-up message to, or cancel a background sub-agent started with task(run_in_background=true). When your turn ends while background sub-agents still run, the run waits for them and you are notified with their results.",
		InputSchema: json.RawMessage(`{
			"type":"object",
			"properties":{
				"run_id":{"type":"string","description":"The sub-agent run_id returned by task"},
				"wait":{"type":"boolean","description":"Wait until the sub-agent finishes before returning"},
				"message":{"type":"string","description":"Optional follow-up instruction to steer or continue the sub-agent"},
				"cancel":{"type":"boolean","description":"Cancel the sub-agent (its partial work is discarded)"}
			},
			"required":["run_id"],
			"additionalProperties":false
		}`),
	}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var a struct {
			RunID   string `json:"run_id"`
			Wait    bool   `json:"wait"`
			Message string `json:"message"`
			Cancel  bool   `json:"cancel"`
		}
		if err := json.Unmarshal(c.Input, &a); err != nil || strings.TrimSpace(a.RunID) == "" {
			return tool.TextResult("run_id is required", true), nil
		}
		sctx := WithScope(ctx, c.Scope)
		targetRunID := strings.TrimSpace(a.RunID)
		if targetRunID == "latest" || strings.HasPrefix(targetRunID, "task_") {
			parentView, perr := e.Get(sctx, c.RunID)
			if perr == nil && len(parentView.Children) > 0 {
				targetRunID = parentView.Children[len(parentView.Children)-1].RunID
			}
		}
		view, err := e.Get(sctx, targetRunID)
		if err != nil {
			return tool.TextResult("sub-agent not found: "+err.Error(), true), nil
		}
		if view.Record.ParentRunID != c.RunID {
			return tool.TextResult("sub-agent does not belong to this run", true), nil
		}
		if a.Cancel {
			if store.TerminalRun(view.Record.Status) {
				return tool.TextResult(fmt.Sprintf("sub-agent %s already ended (%s)", targetRunID, view.Record.Status), false), nil
			}
			if err := e.Cancel(sctx, targetRunID); err != nil {
				return tool.TextResult("cancel sub-agent: "+err.Error(), true), nil
			}
			return tool.TextResult(fmt.Sprintf("sub-agent %s cancelled", targetRunID), false), nil
		}
		if msg := strings.TrimSpace(a.Message); msg != "" {
			if !store.TerminalRun(view.Record.Status) {
				_ = e.Steer(sctx, SteerInput{RunID: a.RunID, Content: TextInput(msg)})
			} else {
				ref, serr := e.Submit(sctx, SubmitRequest{
					TaskID:      view.Record.TaskID,
					Definition:  view.Record.Definition,
					Input:       TextInput(msg),
					ParentRunID: c.RunID,
				})
				if serr != nil {
					return tool.TextResult("follow-up failed: "+serr.Error(), true), nil
				}
				targetRunID = ref.RunID
			}
		}
		if a.Wait {
			view, err = e.WaitTerminal(sctx, targetRunID)
			if err != nil {
				return tool.TextResult("waiting for sub-agent: "+err.Error(), true), nil
			}
		} else {
			view, err = e.Get(sctx, targetRunID)
			if err != nil {
				return tool.TextResult("get sub-agent: "+err.Error(), true), nil
			}
		}
		if !store.TerminalRun(view.Record.Status) {
			return tool.TextResult(fmt.Sprintf("sub-agent %s is %s (turns: %d)", targetRunID, view.Record.Status, view.Record.Turn), false), nil
		}
		if view.Record.Status != store.RunSucceeded {
			errMsg := "sub-agent ended with status " + view.Record.Status
			if view.Record.Error != nil {
				errMsg += ": " + view.Record.Error.Message
			}
			return tool.TextResult(errMsg, true), nil
		}
		if len(view.Record.Output) > 0 {
			return tool.TextResult(string(canonJSON(view.Record.Output)), false), nil
		}
		return tool.TextResult(view.Record.Result, false), nil
	})
}

// tightenChild applies the parent's limits to a child definition: policy
// and sandbox only tighten, network needs both, the budget, environment
// and workdir are the parent's, unset model settings fall back to it;
// with ownTools the child's tools are cut to the parent's.
func tightenChild(parent, child agent.Definition, ownTools bool) agent.Definition {
	child.Policy = policy.Stricter(parent.Policy, child.Policy)
	child.Sandbox = sandbox.Stricter(parent.Sandbox, child.Sandbox)
	child.SandboxNetwork = child.SandboxNetwork && parent.SandboxNetwork
	if ownTools {
		child.Tools = intersect(child.Tools, parent.Tools)
	}
	if len(child.Skills) == 0 {
		child.Skills = parent.Skills // a skill-restricted parent restricts its sub-agents
	}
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
	if child.Temperature == nil && child.TopP == nil {
		child.Temperature, child.TopP = parent.Temperature, parent.TopP
	}
	// A child acts on the same machine and in the same directory as its parent.
	child.Environment = parent.Environment
	child.Workdir = parent.Workdir
	return child
}

// RunChildTask runs child as a sub-agent run of the call's run (a harness
// sub-agent — deep's task — served as an engine child run: its record,
// events, approvals, budget and recovery are the engine's) and waits for
// it. The child is tightened against the parent like the task tool's;
// key fixes its identity, so a re-dispatch attaches to the same child.
func (e *Engine) RunChildTask(ctx context.Context, c tool.Call, child agent.Definition, prompt, description, key string) tool.Result {
	runID, err := e.StartChildTask(ctx, c, child, prompt, description, key)
	if err != nil {
		return tool.TextResult(err.Error(), true)
	}
	return e.awaitTask(ctx, c, runID)
}

// StartChildTask starts child like RunChildTask without waiting (a
// harness' background task: deep's start_async_task served as an engine
// child run) and returns the child run id.
func (e *Engine) StartChildTask(ctx context.Context, c tool.Call, child agent.Definition, prompt, description, key string) (string, error) {
	if depth, err := e.runDepth(c.Scope, c.RunID); err != nil || depth+1 > e.cfg.MaxSubagentDepth {
		return "", fmt.Errorf("sub-agent depth limit %d reached", e.cfg.MaxSubagentDepth)
	}
	parent, err := e.runDefinition(c.Scope, c.RunID)
	if err != nil {
		return "", fmt.Errorf("parent definition: %w", err)
	}
	child = tightenChild(parent, child, false)
	if e.cfg.InheritDefinition != nil {
		child = e.cfg.InheritDefinition(parent, child)
	}
	sum := sha256.Sum256([]byte(key))
	ref, err := e.Submit(WithScope(context.Background(), c.Scope), SubmitRequest{
		RequestID: "task:" + key, TaskID: "task_" + hex.EncodeToString(sum[:])[:16],
		Definition: child, Input: TextInput(prompt), ParentRunID: c.RunID, ParentCallID: c.CallID})
	if err != nil {
		return "", fmt.Errorf("spawn sub-agent: %w", err)
	}
	if c.Emit != nil {
		c.Emit(schema.EventChildStarted, childStartedData{CallID: c.CallID, ChildRunID: ref.RunID,
			ChildTaskID: ref.TaskID, Agent: child.Name, Description: description})
	}
	e.notify()
	return ref.RunID, nil
}

// ChildTaskStatus reports a child run as a background task: running
// (queued / running / draining), waiting, succeeded with its result,
// failed with its error, or cancelled.
func (e *Engine) ChildTaskStatus(ctx context.Context, scope, runID string) (status, result string, err error) {
	v, err := e.Get(WithScope(ctx, scope), runID)
	if err != nil {
		return "", "", err
	}
	r := v.Record
	switch r.Status {
	case store.RunSucceeded:
		return r.Status, r.Result, nil
	case store.RunFailed:
		msg := ""
		if r.Error != nil {
			msg = r.Error.Message
		}
		return r.Status, msg, nil
	}
	return r.Status, "", nil
}

// UpdateChildTask sends new instructions to a child task: steered into
// its active run, else a new run on the child's task continuing its
// conversation; it returns the run that carries them.
func (e *Engine) UpdateChildTask(ctx context.Context, scope, runID, text string) (string, error) {
	sctx := WithScope(ctx, scope)
	v, err := e.Get(sctx, runID)
	if err != nil {
		return "", err
	}
	if !store.TerminalRun(v.Record.Status) {
		if err := e.Steer(sctx, SteerInput{RunID: runID, InputID: id.New("in"), Content: TextInput(text)}); err == nil {
			return runID, nil
		}
	}
	ref, err := e.Submit(sctx, SubmitRequest{TaskID: v.Record.TaskID, Definition: v.Record.Definition, Input: TextInput(text),
		ParentRunID: v.Record.ParentRunID, ParentCallID: v.Record.ParentCallID})
	if err != nil {
		return "", err
	}
	return ref.RunID, nil
}
