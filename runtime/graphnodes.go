package runtime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// --- interrupt --------------------------------------------------------------

// parkInterrupt moves a running interrupt step to waiting, parks the
// run waiting(input) and emits graph.interrupted. Providing a value via
// ProvideInput marks the step succeeded and re-queues the run.
func (e *Engine) parkInterrupt(scope, runID string, n graph.Node, state map[string]json.RawMessage, step *store.GraphStepRecord) nodeOutcome {
	prompt := n.Prompt
	if len(graph.TemplateKeys(prompt)) > 0 {
		if r, err := graph.RenderString(prompt, state); err == nil {
			prompt = r
		}
	}
	err := e.transactRetry(context.Background(), func() {}, func(tx store.Tx) error {
		fresh, err := tx.Runs().Get(context.Background(), scope, runID)
		if err != nil {
			return err
		}
		s, err := tx.Graph().GetStep(context.Background(), scope, runID, step.StepKey)
		if err != nil {
			return err
		}
		if s.Status == store.GraphStepSucceeded {
			return nil // input landed concurrently
		}
		s.Status = store.GraphStepWaiting
		if err := tx.Graph().UpdateStep(context.Background(), &s); err != nil {
			return err
		}
		if err := e.appendEventTx(tx, &schema.Event{
			Scope: scope, TaskID: fresh.TaskID, RunID: runID,
			Type: schema.EventGraphInterrupted,
			Data: eventData(graphInterruptedData{
				Node: step.Node, StepKey: step.StepKey, Prompt: prompt}),
		}); err != nil {
			return err
		}
		if err := e.setStatusTx(tx, &fresh, store.RunWaiting, store.WaitInput,
			"graph interrupt "+step.Node); err != nil {
			return err
		}
		fresh.UpdatedAt = e.now()
		return tx.Runs().Update(context.Background(), &fresh, fresh.Version)
	})
	if err != nil {
		return nodeOutcome{err: errInfo(schema.CodeInternal, err.Error())}
	}
	step.Status = store.GraphStepWaiting
	return nodeOutcome{park: store.WaitInput}
}

// ProvideInput supplies a value to a waiting interrupt node: the step
// records the value as its output and the run re-queues so the graph
// executor folds it into state and continues.
func (e *Engine) ProvideInput(ctx context.Context, runID, node string, value json.RawMessage) error {
	scope := ScopeOf(ctx)
	var taskID string
	err := e.transactRetry(ctx, func() {}, func(tx store.Tx) error {
		run, err := tx.Runs().Get(ctx, scope, runID)
		if err != nil {
			return err
		}
		if run.Status != store.RunWaiting || run.WaitReason != store.WaitInput {
			return schema.Errorf(schema.CodeStateConflict,
				"run %s is not waiting for graph input", runID)
		}
		steps, err := tx.Graph().ListSteps(ctx, scope, runID)
		if err != nil {
			return err
		}
		var match *store.GraphStepRecord
		for i := range steps {
			s := &steps[i]
			if s.Node == node && s.Status == store.GraphStepWaiting {
				if match != nil {
					return schema.Errorf(schema.CodeInvalidInput,
						"multiple interrupt steps wait on node %q", node)
				}
				match = s
			}
		}
		if match == nil {
			return schema.Errorf(schema.CodeNotFound,
				"no interrupt step waiting on node %q", node)
		}
		fin := e.now()
		match.Status = store.GraphStepSucceeded
		match.Output = value
		match.FinishedAt = &fin
		if err := tx.Graph().UpdateStep(ctx, match); err != nil {
			return err
		}
		taskID = run.TaskID
		run.OwnerEpoch = 0
		if err := e.setStatusTx(tx, &run, store.RunQueued, "", "graph input provided"); err != nil {
			return err
		}
		run.UpdatedAt = e.now()
		return tx.Runs().Update(ctx, &run, run.Version)
	})
	if err != nil {
		return err
	}
	_ = taskID
	e.publishRunEvents(scope, runID)
	e.notify()
	return nil
}

// --- tool -------------------------------------------------------------------

// nestedToolCall renders the node's input template and drives the call
// through dispatchCall — the same policy → approval → dispatch →
// execute → save pipeline as agent turns. The call's turn is the
// negative step seq so graph calls are distinguishable from agent turns.
func (e *Engine) nestedToolCall(ctx context.Context, scope, runID string, n graph.Node, state map[string]json.RawMessage, step *store.GraphStepRecord) nodeOutcome {
	var input json.RawMessage
	if step.CallID == "" {
		var err error
		input, err = graph.RenderJSON(n.Input, state)
		if err != nil {
			return nodeOutcome{err: errInfo(schema.CodeInvalidInput, err.Error())}
		}
	}
	call, park, err := e.dispatchCall(ctx, scope, runID, step, n.Tool, input, int(-step.Seq))
	if err != nil {
		return nodeOutcome{err: errInfo(schema.CodeInternal, err.Error())}
	}
	if park != "" {
		return nodeOutcome{park: park}
	}
	switch call.Status {
	case store.CallSucceeded:
		return nodeOutcome{out: graphToolOutput(call.Result)}
	case store.CallDenied, store.CallFailed, store.CallCancelled:
		msg := "tool call " + call.Status
		if call.Result != nil {
			msg = flattenResultText(call.Result)
		}
		code := schema.CodeInvalidOutput
		if call.Status == store.CallDenied {
			code = schema.CodePolicyDenied // a decision: never retried
		}
		return nodeOutcome{err: errInfo(code, msg)}
	}
	return nodeOutcome{err: errInfo(schema.CodeInternal,
		"tool call settled with status "+call.Status)}
}

// graphToolOutput flattens a tool result to a node output: a single
// text block carrying JSON keeps its raw value; otherwise the joined
// text is wrapped as a JSON string.
func graphToolOutput(res *tool.Result) json.RawMessage {
	if res == nil {
		return nil
	}
	text := flattenResultText(res)
	var v any
	if json.Unmarshal([]byte(text), &v) == nil {
		b, _ := json.Marshal(v)
		return b
	}
	b, _ := json.Marshal(text)
	return b
}

func flattenResultText(res *tool.Result) string {
	var b strings.Builder
	for _, blk := range res.Content {
		if blk.Type == schema.BlockText {
			if b.Len() > 0 {
				b.WriteByte('\n')
			}
			b.WriteString(blk.Text)
		}
	}
	return b.String()
}

// --- model ------------------------------------------------------------------

// execGraphModelAt renders the prompt, makes one no-tools model call,
// and when a schema is declared validates the JSON output (retrying
// once with the error fed back). Usage folds into the run at commit.
func (e *Engine) execGraphModelAt(ctx context.Context, scope, runID string, run store.RunRecord, n graph.Node, state map[string]json.RawMessage, step *store.GraphStepRecord) nodeOutcome {
	modelName := run.Definition.Model
	if n.Model != "" {
		modelName = n.Model
	}
	// the node's own model plus the agent's fallback chain (callChain, as
	// in agent turns)
	m, merr := e.resolveModel(modelName)
	if merr != nil {
		return nodeOutcome{err: errInfo(schema.CodeInvalidInput, "model "+modelName+" is not registered")}
	}
	names := append([]string{modelName}, run.Definition.FallbackModels...)
	prompt, err := graph.RenderString(n.Prompt, state)
	if err != nil {
		return nodeOutcome{err: errInfo(schema.CodeInvalidInput, err.Error())}
	}
	var sch *jsonschema.Schema
	if len(n.Schema) > 0 {
		var cerr error
		sch, cerr = compileGraphSchema(n.Schema)
		if cerr != nil {
			return nodeOutcome{err: errInfo(schema.CodeInvalidInput,
				"node schema: "+cerr.Error())}
		}
		prompt += "\n\nRespond with a single JSON value that validates " +
			"against this JSON Schema (no prose, no code fences):\n" +
			string(n.Schema)
	}
	var usage *schema.Usage
	served := m // the model that answered the last call
	callModel := func(userText string) (*schema.Message, error) {
		req := &model.Request{
			Messages: []schema.Message{{
				ID:   "graph-" + step.StepKey,
				Role: schema.RoleUser,
				Content: []schema.Block{{Type: schema.BlockText,
					Text: userText}},
				CreatedAt: e.now(),
			}},
			ToolChoice:      "none", // graph model nodes never use tools
			MaxOutputTokens: run.Definition.MaxOutputTokens,
			Temperature:     run.Definition.Temperature,
			TopP:            run.Definition.TopP,
			Stop:            run.Definition.Stop,
		}
		ioCtx, capt := e.modelIOCapture(ctx, run.Definition)
		defer func() {
			info := served.Info()
			e.saveModelIO(scope, run.TaskID, runID, "graph", step.Node, info.Provider+"/"+info.Model, capt)
		}()
		stream := func(cctx context.Context, rq *model.Request) (*schema.Message, error) {
			res, err := e.callChain(cctx, rq, chainCall{names: names, primary: m, onRefusal: run.Definition.OnRefusal,
				onFallback: func(from, to, reason string) { e.recordFallback(scope, run.TaskID, runID, from, to, reason) }})
			served = res.used
			return res.msg, err
		}
		msg, err := e.agentWrapModel(run, m, stream)(ioCtx, req)
		if err == nil && msg != nil && msg.Usage != nil {
			if usage == nil {
				usage = &schema.Usage{Known: true}
			}
			usage.Add(msg.Usage)
		}
		return msg, err
	}
	servedName := func() string { info := served.Info(); return info.Provider + "/" + info.Model }
	msg, err := callModel(prompt)
	if err != nil {
		code := schema.CodeProviderUnavailable
		if schema.CodeOf(err) == schema.CodeModelRefused {
			code = schema.CodeModelRefused
		}
		return nodeOutcome{err: errInfo(code, err.Error())}
	}
	oc := nodeOutcome{model: servedName()}
	oc.usage = usage
	text := messageText(msg)
	if sch == nil {
		oc.out = graph.ModelOutput(text)
		return oc
	}
	for attempt := 0; ; attempt++ {
		v, verr := validateGraphJSON(sch, text)
		if verr == nil {
			b, _ := json.Marshal(v)
			oc.out = b
			return oc
		}
		if attempt >= 1 {
			return nodeOutcome{usage: oc.usage, model: oc.model,
				err: errInfo(schema.CodeInvalidOutput,
					"model output failed schema validation: "+verr.Error())}
		}
		msg, err = callModel(prompt + "\n\nThe previous output failed " +
			"schema validation: " + verr.Error() +
			"\nRespond again with only the JSON value.")
		if err != nil {
			return nodeOutcome{usage: oc.usage, model: oc.model,
				err: errInfo(schema.CodeProviderUnavailable, err.Error())}
		}
		oc.model = servedName()
		text = messageText(msg)
	}
}

func messageText(m *schema.Message) string {
	if m == nil {
		return ""
	}
	return schema.Text(m.Content)
}

var graphSchemaCache sync.Map // raw schema -> *jsonschema.Schema

func compileGraphSchema(raw json.RawMessage) (*jsonschema.Schema, error) {
	key := string(raw)
	if v, ok := graphSchemaCache.Load(key); ok {
		return v.(*jsonschema.Schema), nil
	}
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	c := jsonschema.NewCompiler()
	const url = "https://threads3.invalid/graph-node-schema.json"
	if err := c.AddResource(url, doc); err != nil {
		return nil, err
	}
	sch, err := c.Compile(url)
	if err != nil {
		return nil, err
	}
	actual, _ := graphSchemaCache.LoadOrStore(key, sch)
	return actual.(*jsonschema.Schema), nil
}

func validateGraphJSON(sch *jsonschema.Schema, text string) (any, error) {
	doc, err := jsonschema.UnmarshalJSON(strings.NewReader(text))
	if err != nil {
		return nil, fmt.Errorf("output is not valid JSON: %w", err)
	}
	if err := sch.Validate(doc); err != nil {
		return nil, err
	}
	var v any
	if err := json.Unmarshal([]byte(text), &v); err != nil {
		return nil, err
	}
	return v, nil
}

// --- agent ------------------------------------------------------------------

// execGraphAgentAt submits a child run for the named agent. The child
// request id "graph:<run_id>:<step_key>" makes recovery idempotent:
// re-dispatch attaches to the same child via request dedup.
func (e *Engine) execGraphAgentAt(ctx context.Context, scope, runID string, run store.RunRecord, n graph.Node, state map[string]json.RawMessage, step *store.GraphStepRecord) nodeOutcome {
	if step.ChildRunID == "" {
		prompt, err := graph.RenderString(n.Prompt, state)
		if err != nil {
			return nodeOutcome{err: errInfo(schema.CodeInvalidInput, err.Error())}
		}
		name := n.Agent
		if name == "" {
			name = "general"
		}
		depth, err := e.runDepth(scope, runID)
		if err != nil {
			return nodeOutcome{err: errInfo(schema.CodeInternal, err.Error())}
		}
		if depth+1 > e.cfg.MaxSubagentDepth {
			return nodeOutcome{err: errInfo(schema.CodeBudgetExhausted,
				fmt.Sprintf("sub-agent depth limit %d reached", e.cfg.MaxSubagentDepth))}
		}
		child, err := e.childDefinition(scope, name, run.Definition)
		if err != nil {
			return nodeOutcome{err: errInfo(schema.CodeInvalidInput, err.Error())}
		}
		child.Graph = "" // graph agent nodes spawn agent runs
		requestID := "graph:" + runID + ":" + step.StepKey
		if a := graphAttempt(ctx); a > 1 { // a retry spawns a fresh child
			requestID += "#a" + strconv.Itoa(a)
		}
		sum := sha256.Sum256([]byte(requestID))
		ref, err := e.Submit(WithScope(context.Background(), scope), SubmitRequest{
			RequestID:  requestID,
			TaskID:     "task_" + hex.EncodeToString(sum[:])[:16],
			Definition: child, Input: TextInput(prompt),
			ParentRunID: runID, ParentCallID: step.StepKey,
		})
		if err != nil {
			return nodeOutcome{err: errInfo(schema.CodeInternal, err.Error())}
		}
		step.ChildRunID = ref.RunID
		if err := e.transact(context.Background(), func(tx store.Tx) error {
			return tx.Graph().UpdateStep(context.Background(), step)
		}); err != nil {
			return nodeOutcome{err: errInfo(schema.CodeInternal, err.Error())}
		}
		e.appendToolEvent(scope, runID, run.TaskID, schema.EventChildStarted,
			childStartedData{CallID: step.StepKey, ChildRunID: ref.RunID,
				ChildTaskID: ref.TaskID, Agent: name,
				Description: "graph node " + step.Node})
	}
	view, park, err := e.awaitGraphChild(ctx, scope, runID, step)
	if err != nil {
		if ctx.Err() != nil {
			return nodeOutcome{park: "cancel"} // resume decides
		}
		return nodeOutcome{err: errInfo(schema.CodeInternal, err.Error())}
	}
	if park != "" {
		return nodeOutcome{park: park}
	}
	e.appendToolEvent(scope, runID, run.TaskID, schema.EventChildCompleted,
		childCompletedData{CallID: step.StepKey, ChildRunID: step.ChildRunID,
			Status: view.Record.Status})
	if view.Record.Status != store.RunSucceeded {
		msg := "sub-agent ended with status " + view.Record.Status
		if view.Record.Error != nil {
			msg += ": " + view.Record.Error.Message
		}
		return nodeOutcome{err: errInfo(schema.CodeInternal, msg)}
	}
	result := view.Record.Result
	if result == "" {
		result = "(sub-agent finished without a final message)"
	}
	b, _ := json.Marshal(result)
	return nodeOutcome{out: b}
}

// appendToolEvent persists one engine event outside the step tx.
func (e *Engine) appendToolEvent(scope, runID, taskID, typ string, data any) {
	e.logTx("emit "+typ, runID, e.transact(context.Background(), func(tx store.Tx) error {
		return e.appendEventTx(tx, &schema.Event{
			Scope: scope, TaskID: taskID, RunID: runID,
			Type: typ, Data: eventData(data),
		})
	}))
}

// --- parallel / subgraph ----------------------------------------------------

// agentWrapModel runs the definition's agentkit wrap_model_call hooks
// around a graph model node's call (request and reply shaping: PII,
// reply checks, redaction, ...). A node has no thread state, no tools and
// no before/after_model steps.
func (e *Engine) agentWrapModel(run store.RunRecord, m model.Model, stream func(context.Context, *model.Request) (*schema.Message, error)) func(context.Context, *model.Request) (*schema.Message, error) {
	var wraps []agentkit.WrapModelCallHook
	for _, mw := range e.agentMiddlewareFor(run.Definition) {
		if w, ok := mw.(agentkit.WrapModelCallHook); ok && slices.Contains(agentkit.HooksOf(mw), "wrap_model_call") {
			wraps = append(wraps, w)
		}
	}
	if len(wraps) == 0 {
		return stream
	}
	return func(ctx context.Context, req *model.Request) (*schema.Message, error) {
		handler := func(ctx context.Context, r *agentkit.ModelRequest) (*agentkit.ModelResponse, error) {
			cp := *req
			cp.System, cp.Messages, cp.ToolChoice, cp.ResponseFormat = r.System, r.Messages, r.ToolChoice, r.ResponseFormat
			msg, err := stream(ctx, &cp)
			if err != nil {
				return nil, err
			}
			return &agentkit.ModelResponse{Message: msg}, nil
		}
		for i := len(wraps) - 1; i >= 0; i-- {
			w, next := wraps[i], handler
			handler = func(ctx context.Context, r *agentkit.ModelRequest) (*agentkit.ModelResponse, error) {
				return w.WrapModelCall(ctx, r, next)
			}
		}
		resp, err := handler(ctx, &agentkit.ModelRequest{Model: m, System: req.System, Messages: req.Messages, ToolChoice: req.ToolChoice,
			ResponseFormat: req.ResponseFormat, Runtime: &agentkit.Runtime{Thread: run.Scope + "/" + run.ID}})
		if err != nil || resp == nil || resp.Message == nil {
			if err == nil {
				err = errors.New("graph model node: middleware returned no reply")
			}
			return nil, err
		}
		return resp.Message, nil
	}
}
