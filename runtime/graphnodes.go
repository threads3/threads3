package runtime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/threads3/framework/agentkit"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/internal/tokens"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// --- interrupt --------------------------------------------------------------

// parkInterrupt moves a running interrupt step to waiting, parks the
// run waiting(input) and emits graph.interrupted. Providing a value via
// ProvideInput marks the step succeeded and re-queues the run.
func (e *Engine) parkInterrupt(scope, runID string, run store.RunRecord, n graph.Node, state map[string]json.RawMessage, step *store.GraphStepRecord) nodeOutcome {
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
		e.appendEventTx(tx, &schema.Event{
			Scope: scope, TaskID: fresh.TaskID, RunID: runID,
			Type: schema.EventGraphInterrupted,
			Data: eventData(graphInterruptedData{
				Node: step.Node, StepKey: step.StepKey, Prompt: prompt}),
		})
		e.setStatusTx(tx, &fresh, store.RunWaiting, store.WaitInput,
			"graph interrupt "+step.Node)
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
		e.setStatusTx(tx, &run, store.RunQueued, "", "graph input provided")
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
func (e *Engine) nestedToolCall(ctx context.Context, scope, runID string, run store.RunRecord, n graph.Node, state map[string]json.RawMessage, step *store.GraphStepRecord) nodeOutcome {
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
func (e *Engine) execGraphModelAt(ctx context.Context, scope, runID string, run store.RunRecord, g graph.Graph, n graph.Node, state map[string]json.RawMessage, step *store.GraphStepRecord) nodeOutcome {
	modelName := run.Definition.Model
	if n.Model != "" {
		modelName = n.Model
	}
	// the node's own model plus the agent's fallback chain — each
	// candidate gets its own retry; capability gaps skip a fallback.
	var candModels []model.Model
	for _, name := range append([]string{modelName}, run.Definition.FallbackModels...) {
		cm, _ := e.resolveModel(name) // unresolved: nil, skipped
		candModels = append(candModels, cm)
	}
	m := candModels[0]
	if m == nil {
		return nodeOutcome{err: errInfo(schema.CodeInvalidInput, "model "+modelName+" is not registered")}
	}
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
		cands := candModels
		stream := func(cctx context.Context, rq *model.Request) (*schema.Message, error) {
			var got *schema.Message
			var err error
			streamed := false
			for ci, cm := range cands {
				// capability gaps rule out candidates other than the
				// node's primary (as in agent turns)
				if cm == nil || (cm.Info() != m.Info() && capabilityGap(cm, rq, tokens.Messages(rq.Messages)) != "") {
					continue
				}
				var st model.Stream
				got, err = nil, nil
				st, err = cm.Stream(cctx, rq)
				if err != nil {
					if !fallbackable(err) || ci == len(cands)-1 {
						return nil, err
					}
					continue
				}
				got, err = model.Collect(st, func(model.StreamEvent) { streamed = true })
				if err == nil {
					served = cm
					if got != nil && got.StopReason == schema.StopRefusal && ci < len(cands)-1 {
						continue // a refusal tries the next model
					}
				}
				if err == nil || streamed || !fallbackable(err) {
					break
				}
			}
			if err == nil && got != nil && got.StopReason == schema.StopRefusal && run.Definition.OnRefusal == "fail" {
				return nil, refusalErr(got)
			}
			return got, err
		}
		msg, err := e.graphModelMiddleware(ioCtx, run, step, req, m, &cands, stream)
		if err == nil && msg != nil && msg.Usage != nil {
			if usage == nil {
				usage = &schema.Usage{Known: true}
			}
			usage.InputTokens += msg.Usage.InputTokens
			usage.OutputTokens += msg.Usage.OutputTokens
			usage.CacheReadTokens += msg.Usage.CacheReadTokens
			usage.CacheWriteTokens += msg.Usage.CacheWriteTokens
			usage.ReasoningTokens += msg.Usage.ReasoningTokens
			usage.Known = usage.Known && msg.Usage.Known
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
		oc.out = graphModelOutput(text)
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
		if msg != nil && msg.Usage != nil && usage != nil {
			usage.InputTokens += msg.Usage.InputTokens
			usage.OutputTokens += msg.Usage.OutputTokens
		}
		oc.model = servedName()
		text = messageText(msg)
	}
}

// graphModelOutput keeps parseable JSON as a raw value; plain text is
// wrapped as a JSON string.
func graphModelOutput(text string) json.RawMessage {
	trimmed := strings.TrimSpace(text)
	var v any
	if json.Unmarshal([]byte(trimmed), &v) == nil {
		b, _ := json.Marshal(v)
		return b
	}
	b, _ := json.Marshal(text)
	return b
}

func messageText(m *schema.Message) string {
	if m == nil {
		return ""
	}
	var b strings.Builder
	for _, blk := range m.Content {
		if blk.Type == schema.BlockText {
			b.WriteString(blk.Text)
		}
	}
	return b.String()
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
func (e *Engine) execGraphAgentAt(ctx context.Context, scope, runID string, run store.RunRecord, g graph.Graph, n graph.Node, state map[string]json.RawMessage, step *store.GraphStepRecord) nodeOutcome {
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
	_ = e.transact(context.Background(), func(tx store.Tx) error {
		e.appendEventTx(tx, &schema.Event{
			Scope: scope, TaskID: taskID, RunID: runID,
			Type: typ, Data: eventData(data),
		})
		return nil
	})
}

// --- parallel / subgraph ----------------------------------------------------

// execGraphParallelAt runs each branch graph concurrently (≤4) inside
// its own "p:<node>:<i>" branch prefix on a copy of the parent state.
// Completed branch outputs merge into the parent state keys named by
// each branch graph's Output field (Validate requires a non-last
// reducer when branches collide).
func (e *Engine) execGraphParallelAt(ctx context.Context, scope, runID string, run store.RunRecord, g graph.Graph, n graph.Node, state map[string]json.RawMessage, step *store.GraphStepRecord, depth int) nodeOutcome {
	type branchResult struct {
		out  json.RawMessage
		park string
		err  *store.ErrorInfo
	}
	results := make([]branchResult, len(n.Branches))
	sem := make(chan struct{}, 4) // at most four branches run at once
	var wg sync.WaitGroup
	for i, bname := range n.Branches {
		wg.Add(1)
		go func(i int, bname string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			bg, err := e.graphByName(bname)
			if err != nil {
				results[i].err = errInfo(schema.CodeInternal, err.Error())
				return
			}
			branch := stepKey(step.Branch, fmt.Sprintf("p:%s:%d", step.Node, i))
			bstate := copyState(state)
			park, einfo := e.execGraphSeq(ctx, scope, runID, bg, bstate, branch, depth+1)
			if einfo != nil {
				results[i].err = einfo
				return
			}
			if park != "" {
				results[i].park = park
				return
			}
			if v, ok := bstate[bg.Output]; ok {
				results[i].out = v
			}
		}(i, bname)
	}
	wg.Wait()
	park := ""
	// The node output is one {key: value} map per branch, in branch
	// order; the commit folds each through the key's reducer so
	// colliding keys merge instead of overwriting.
	folds := make([]map[string]json.RawMessage, 0, len(results))
	for i, r := range results {
		if r.err != nil {
			return nodeOutcome{err: r.err}
		}
		if r.park != "" {
			park = r.park
		}
		if r.out != nil {
			bg, _ := e.graphByName(n.Branches[i])
			folds = append(folds, map[string]json.RawMessage{bg.Output: r.out})
		}
	}
	if park != "" {
		return nodeOutcome{park: park}
	}
	b, _ := json.Marshal(folds)
	return nodeOutcome{out: b}
}

// execGraphSubgraphAt runs another graph inside "s:<node>" with a
// state initialized from InMap; at END, OutMap entries fold child
// values back into the mapped parent keys.
func (e *Engine) execGraphSubgraphAt(ctx context.Context, scope, runID string, run store.RunRecord, g graph.Graph, n graph.Node, state map[string]json.RawMessage, step *store.GraphStepRecord, depth int) nodeOutcome {
	sg, err := e.graphByName(n.Graph)
	if err != nil {
		return nodeOutcome{err: errInfo(schema.CodeInternal, err.Error())}
	}
	child := map[string]json.RawMessage{}
	for pk, ck := range n.InMap {
		if v, ok := graph.Get(state, pk); ok {
			child[ck] = v
		}
	}
	// Record the child init for replay observability.
	if len(step.Input) == 0 {
		if b, merr := json.Marshal(child); merr == nil {
			step.Input = b
			_ = e.transact(context.Background(), func(tx store.Tx) error {
				return tx.Graph().UpdateStep(context.Background(), step)
			})
		}
	}
	branch := stepKey(step.Branch, "s:"+step.Node)
	park, einfo := e.execGraphSeq(ctx, scope, runID, sg, child, branch, depth+1)
	if einfo != nil {
		return nodeOutcome{err: einfo}
	}
	if park != "" {
		return nodeOutcome{park: park}
	}
	folds := map[string]json.RawMessage{}
	for ck, pk := range n.OutMap {
		if v, ok := child[ck]; ok {
			folds[pk] = v
		}
	}
	b, _ := json.Marshal(folds)
	return nodeOutcome{out: b}
}

// execGraphMapAt runs the node's child graph once per element of the Items
// array (at most Concurrency at a time). Every item is its own branch with a
// deterministic step prefix, so after a crash finished items replay their
// recorded steps and running ones resume. The output is the array of the child
// graph's Output value per item, in item order.
func (e *Engine) execGraphMapAt(ctx context.Context, scope, runID string, run store.RunRecord, g graph.Graph, n graph.Node, state map[string]json.RawMessage, step *store.GraphStepRecord, depth int) nodeOutcome {
	raw, ok := graph.Get(state, n.Items)
	if !ok {
		return nodeOutcome{err: errInfo(schema.CodeInvalidInput, fmt.Sprintf("迭代：变量 %q 没有值", n.Items))}
	}
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return nodeOutcome{err: errInfo(schema.CodeInvalidInput, fmt.Sprintf("迭代：变量 %q 不是数组", n.Items))}
	}
	max := n.MaxItems
	if max <= 0 {
		max = graph.DefaultMapMaxItems
	}
	if len(items) > max {
		return nodeOutcome{err: errInfo(schema.CodeInvalidInput, fmt.Sprintf("迭代：共 %d 项，超过上限 %d", len(items), max))}
	}
	cg, err := e.graphByName(n.Graph)
	if err != nil {
		return nodeOutcome{err: errInfo(schema.CodeInternal, err.Error())}
	}
	conc := n.Concurrency
	if conc <= 0 {
		conc = 1
	}
	itemKey := n.ItemKeyOrDefault()
	type itemResult struct {
		out  json.RawMessage
		park string
		err  *store.ErrorInfo
		ran  bool
	}
	results := make([]itemResult, len(items))
	var failed atomic.Bool
	runItem := func(i int) {
		if failed.Load() || ctx.Err() != nil {
			return // an earlier item failed (or the run ended): do not start more
		}
		cstate := copyState(state)
		cstate[itemKey] = items[i]
		if n.IndexKey != "" {
			cstate[n.IndexKey], _ = json.Marshal(i)
		}
		branch := stepKey(step.Branch, fmt.Sprintf("m:%s#%d:%d", step.Node, step.Iteration, i))
		park, einfo := e.execGraphSeq(ctx, scope, runID, cg, cstate, branch, depth+1)
		results[i].ran = true
		switch {
		case einfo != nil:
			results[i].err = einfo
			failed.Store(true)
		case park != "":
			results[i].park = park
		default:
			if v, ok := cstate[cg.Output]; ok {
				results[i].out = v
			}
		}
	}
	var wg sync.WaitGroup
	if conc == 1 {
		for i := range items { // in order, stopping at the first failure
			runItem(i)
		}
	} else {
		sem := make(chan struct{}, conc)
		for i := range items {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				runItem(i)
			}(i)
		}
	}
	wg.Wait()
	park := ""
	outs := make([]json.RawMessage, len(items))
	for i, r := range results {
		if r.err != nil {
			return nodeOutcome{err: errInfo(r.err.Code, fmt.Sprintf("迭代第 %d 项失败：%s", i+1, r.err.Message))}
		}
		if r.park != "" {
			park = r.park
		}
		if r.out != nil {
			outs[i] = r.out
		} else {
			outs[i] = json.RawMessage("null")
		}
	}
	if ctx.Err() != nil {
		return nodeOutcome{err: errInfo(schema.CodeCancelled, "cancelled")}
	}
	if park != "" {
		return nodeOutcome{park: park}
	}
	b, _ := json.Marshal(outs)
	return nodeOutcome{out: b}
}

// --- usage ------------------------------------------------------------------

// foldGraphUsage adds a nested model node's usage to the run and
// records the manifest (kind=graph).
func (e *Engine) foldGraphUsage(scope, runID string, stepSeq int64, modelName string, u *schema.Usage) {
	_ = e.transactRetry(context.Background(), func() {}, func(tx store.Tx) error {
		run, err := tx.Runs().Get(context.Background(), scope, runID)
		if err != nil {
			return err
		}
		run.Usage.InputTokens += u.InputTokens
		run.Usage.OutputTokens += u.OutputTokens
		run.Usage.CacheReadTokens += u.CacheReadTokens
		run.Usage.CacheWriteTokens += u.CacheWriteTokens
		run.Usage.ReasoningTokens += u.ReasoningTokens
		run.Usage.Known = run.Usage.Known && u.Known
		run.UpdatedAt = e.now()
		if err := tx.Runs().Update(context.Background(), &run, run.Version); err != nil {
			return err
		}
		return tx.Manifests().Insert(context.Background(), &store.ManifestRecord{
			Scope: scope, RunID: runID, Turn: int(-stepSeq), Kind: "graph",
			Model: modelName, ActualInputTokens: u.InputTokens,
			StrategyVersion: compactStrategyVersion,
			CreatedAt:       e.now(),
		})
	})
}

// graphModelMiddleware runs a graph model node's call through the agent's
// middleware like an agent turn: before_model (request edits, finish,
// model routing — permission-checked), wrap_model_call around the call and
// after_model (edits, send-back ≤ maxModelRetries, fail-closed failures
// fail the node). before_agent does not run (a node is not an agent run),
// there is no history to fold, and state writes are not committed (graph
// steps commit their own outputs).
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

func (e *Engine) graphModelMiddleware(ctx context.Context, run store.RunRecord, step *store.GraphStepRecord, req *model.Request, m model.Model,
	cands *[]model.Model, stream func(context.Context, *model.Request) (*schema.Message, error)) (*schema.Message, error) {
	stream = e.agentWrapModel(run, m, stream)
	mws := e.middlewareFor(run.Definition)
	if len(mws) == 0 {
		return stream(ctx, req)
	}
	mc := &ModelCall{Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID, Turn: run.Turn + 1, Definition: run.Definition,
		Model: m, Capabilities: m.Capabilities(), Request: req}
	if usesState(mws) {
		mc.State = e.loadState(ctx, run.Scope, run.TaskID, run.ID)
	}
	defer func() {
		for i := range mc.notes {
			if mc.notes[i].CallID == "" {
				mc.notes[i].CallID = "node:" + step.Node
			}
		}
		e.recordMiddlewareNotes(run.Scope, run.TaskID, run.ID, mc.notes)
	}()
	e.beforeModel(ctx, mws, mc, false)
	switch {
	case mc.failed != nil:
		return nil, mc.failed
	case mc.finish != nil:
		return &schema.Message{ID: "graph-" + step.StepKey, Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
			Content: []schema.Block{{Type: schema.BlockText, Text: *mc.finish}}, CreatedAt: e.now(), Usage: &schema.Usage{Known: true}}, nil
	case mc.calls != nil:
		// a model node runs no tools: the node calls its model as usual
		mc.calls = nil
		mc.notes = append(mc.notes, MiddlewareNote{Middleware: "engine", Hook: "before_model", Note: "CallTools ignored: a graph model node runs no tools", Decision: DecisionNote})
	}
	if mc.useModel != "" {
		if rm, err := e.resolveModel(mc.useModel); err == nil {
			// routed model first, the node's primary and fallbacks behind
			*cands = append([]model.Model{rm}, *cands...)
			mc.Model, mc.Capabilities = rm, rm.Capabilities()
		}
	}
	req = mc.Request
	for attempt := 0; ; attempt++ {
		msg, err := wrapModel(mws, mc, stream)(ctx, req)
		if err != nil {
			return nil, err
		}
		if msg == nil {
			return nil, schema.Errorf(schema.CodeInvalidOutput, "model returned no message")
		}
		mc.retry = nil
		e.afterModel(ctx, mws, mc, msg)
		if mc.failed != nil {
			return nil, mc.failed
		}
		if mc.retry == nil || attempt >= maxModelRetries {
			return msg, nil
		}
		req = mc.Request
		req.Messages = append(append([]schema.Message(nil), req.Messages...), *msg, schema.Message{
			Role: schema.RoleUser, CreatedAt: e.now(),
			Content: []schema.Block{{Type: schema.BlockText, Text: "[threads3] Your previous reply was rejected: " + *mc.retry + " Write the reply again."}},
		})
		mc.Request = req
	}
}
