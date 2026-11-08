package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/checkpoint/storesaver"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// The agent turn loop on agentkit (design 23 R4, behind
// the engine's only agent turn loop): one agentkit thread per
// run, checkpointed in the engine store (scope "kernel-agent"); every
// model and tool step is projected into the domain tables (messages,
// events, the run's turn) in the transaction that records the step
// (agentkit.WithCommit), so APIs and UIs read the same rows as before.

// agentRun identifies the run an agentkit step belongs to (run-time
// context of the invocation).
type agentRun struct {
	scope, taskID, runID string
	// activity is when active time was last folded into the run (each
	// projected step adds the time since).
	activity *time.Time
}

// budgetHit records the budget that ended the thread (the worker then
// runs the engine's wrap-up turn).
var budgetHit = kernel.NewChannel[string]("engine_budget_hit")

// engineBudget is the engine's budget check before every model call: on
// exhaustion the thread ends and the worker runs wrapUpTurn (one
// tool-free summary call, then failed/budget_exhausted).
type engineBudget struct{ e *Engine }

func (engineBudget) Name() string { return "engine_budget" }
func (engineBudget) Channels() []kernel.ChannelDef {
	// mwState: tools and wrappers write middleware state even without a chain
	return []kernel.ChannelDef{budgetHit, compacted, mwState}
}

// compacted marks a step that replaced the thread's messages with the
// context compactNow already wrote to the tables (projection skips it).
var compacted = kernel.NewChannel[int64]("engine_compacted")

// chainInfoFor describes a definition's whole chain: the runtime
// middleware, then the agentkit middleware (one digest over both).
func (e *Engine) chainInfoFor(def agent.Definition) (ChainInfo, bool) {
	mws, _ := e.chainFor(def)
	ak := append([]agentkit.Middleware(nil), e.cfg.AgentMiddleware...)
	if e.cfg.DefinitionAgentMiddleware != nil {
		ak = append(ak, e.cfg.DefinitionAgentMiddleware(def)...)
	}
	if len(mws) == 0 && len(ak) == 0 {
		return ChainInfo{}, false
	}
	info := DescribeChain(mws)
	if len(ak) > 0 {
		ai := agentkit.DescribeChain(ak)
		for _, ae := range ai.Entries {
			ce := ChainEntry{Name: ae.Name, Type: ae.Type, Hooks: ae.Hooks, Phase: Phase(ae.Phase), Fail: ae.Fail, Tools: ae.Tools,
				ConfigDigest: ae.ConfigDigest, Restricted: ae.Restricted}
			for _, p := range ae.Permissions {
				ce.Permissions = append(ce.Permissions, Permission(p))
			}
			info.Entries = append(info.Entries, ce)
		}
		info.Warnings = append(info.Warnings, ai.Warnings...)
		raw, _ := json.Marshal(info.Entries)
		sum := sha256.Sum256(raw)
		info.Digest = "sha256:" + hex.EncodeToString(sum[:])
	}
	return info, true
}

// activeContext reads the run and its active messages.
func (e *Engine) activeContext(ctx context.Context, ar agentRun) (store.RunRecord, []store.MessageRecord, error) {
	var run store.RunRecord
	var msgs []store.MessageRecord
	err := e.readTx(ctx, func(tx store.Tx) (err error) {
		if run, err = tx.Runs().Get(ctx, ar.scope, ar.runID); err != nil {
			return err
		}
		msgs, err = e.msgs(tx).List(ctx, ar.scope, ar.runID)
		return err
	})
	var active []store.MessageRecord
	for _, mr := range msgs {
		if mr.Seq >= run.ContextStartSeq {
			active = append(active, mr)
		}
	}
	return run, active, err
}

func historyOf(active []store.MessageRecord) []HistoryMessage {
	out := make([]HistoryMessage, len(active))
	for i, mr := range active {
		out[i] = HistoryMessage{Seq: mr.Seq, Message: mr.Message}
	}
	return out
}

// compact runs the engine's context compaction when the active context
// is near the model's window: compactNow commits the summary and the new
// context start; the thread then continues from the tables' context.
// ended reports that the run was finalized (compaction impossible/failed).
func (b engineBudget) compact(ctx context.Context, ar agentRun, c *agentkit.Context, run store.RunRecord) (ended bool, err error) {
	e := b.e
	m, err := e.resolveModel(run.Definition.Model)
	if err != nil {
		return false, err
	}
	var msgs []store.MessageRecord
	if err := e.readTx(ctx, func(tx store.Tx) (err error) { msgs, err = e.msgs(tx).List(ctx, ar.scope, ar.runID); return }); err != nil {
		return false, err
	}
	var active []store.MessageRecord
	for _, mr := range msgs {
		if mr.Seq >= run.ContextStartSeq {
			active = append(active, mr)
		}
	}
	est := e.estimateContext(ctx, ar.scope, ar.runID, active)
	if !compactionNeeded(est, int64(run.Definition.MaxOutputTokens), int64(m.Capabilities().MaxContext)) {
		return false, nil
	}
	activity := e.now()
	if ar.activity != nil {
		activity = *ar.activity
	}
	if e.compactNow(ctx, ar.scope, ar.runID, run.Version, run, active, m, est, &activity) {
		return true, nil
	}
	var cur store.RunRecord
	if err := e.readTx(ctx, func(tx store.Tx) (err error) {
		if cur, err = tx.Runs().Get(ctx, ar.scope, ar.runID); err != nil {
			return err
		}
		msgs, err = e.msgs(tx).List(ctx, ar.scope, ar.runID)
		return err
	}); err != nil {
		return false, err
	}
	hist := []schema.Message{{ID: agentkit.RemoveAll}}
	for _, mr := range msgs {
		if mr.Seq >= cur.ContextStartSeq {
			hist = append(hist, mr.Message)
		}
	}
	c.Write(agentkit.Messages.Set(hist), compacted.Set(cur.ContextStartSeq))
	return false, nil
}

func (b engineBudget) BeforeModel(ctx context.Context, c *agentkit.Context) error {
	ar, ok := kernel.ContextAs[agentRun](ctx)
	if !ok {
		return nil
	}
	var run store.RunRecord
	if err := b.e.readTx(ctx, func(tx store.Tx) (err error) { run, err = tx.Runs().Get(ctx, ar.scope, ar.runID); return }); err != nil {
		return err
	}
	if ar.activity != nil && b.e.now().After(*ar.activity) {
		run.ActiveTime += b.e.now().Sub(*ar.activity)
	}
	if msg := b.e.budgetExceeded(&run); msg != "" {
		c.Write(budgetHit.Set(msg))
		c.JumpTo(agentkit.JumpEnd)
		return nil
	}
	ended, err := b.compact(ctx, ar, c, run)
	if err != nil {
		return err
	}
	if ended {
		c.Write(runEndChannel.Set(runEnd{Finalized: true}))
		c.JumpTo(agentkit.JumpEnd)
	}
	return nil
}

const agentSaverScope = "kernel-agent"

// steerMsgPrefix marks a steered input folded into a thread: message id
// = prefix + input id (deterministic, so a re-run never adds it twice).
const steerMsgPrefix = "input-"

// engineSteer serves the engine's accepted steer inputs as the agentkit
// steer queue; projecting the folded message marks the input applied in
// the same transaction (Ack is a no-op).
type engineSteer struct{ e *Engine }

func splitThread(thread string) (scope, runID string) {
	i := strings.LastIndex(thread, "/")
	if i < 0 {
		return "", thread
	}
	return thread[:i], thread[i+1:]
}

func (s engineSteer) Push(context.Context, string, schema.Message) error {
	return errors.New("runtime: steer through Engine.Steer")
}

func (s engineSteer) Pending(ctx context.Context, thread string) ([]schema.Message, error) {
	scope, runID := splitThread(thread)
	var ins []store.InputRecord
	err := s.e.readTx(ctx, func(tx store.Tx) (err error) {
		ins, err = tx.Inputs().AcceptedSteer(ctx, scope, runID)
		return err
	})
	out := make([]schema.Message, len(ins))
	for i, in := range ins {
		out[i] = schema.Message{ID: steerMsgPrefix + in.ID, Role: schema.RoleUser, Content: in.Content, CreatedAt: in.CreatedAt}
	}
	return out, err
}

func (engineSteer) Ack(context.Context, string, []string) error { return nil }

// agentFor builds the agentkit agent of a run's definition.
// taskStateScope keeps the channels of a task's agentkit middleware
// between its runs (one thread per run; agentkit middleware state is
// task-level like the runtime chain's), keyed <scope>/<task> → channel.
const taskStateScope = "agent-task-state"

// carriedChannels are the state channels the run's agentkit middleware
// declare (AgentMiddleware / DefinitionAgentMiddleware).
func (e *Engine) carriedChannels(def agent.Definition) []string {
	mws := append([]agentkit.Middleware(nil), e.cfg.AgentMiddleware...)
	if e.cfg.DefinitionAgentMiddleware != nil {
		mws = append(mws, e.cfg.DefinitionAgentMiddleware(def)...)
	}
	var out []string
	for _, m := range mws {
		if cp, ok := m.(agentkit.ChannelProvider); ok {
			for _, ch := range cp.Channels() {
				if !slices.Contains(out, ch.Name()) {
					out = append(out, ch.Name())
				}
			}
		}
	}
	return out
}

// loadTaskState returns the carried channel values of the run's task as
// writes seeding a new thread.
func (e *Engine) loadTaskState(ctx context.Context, run store.RunRecord) ([]kernel.Write, error) {
	names := e.carriedChannels(run.Definition)
	if len(names) == 0 {
		return nil, nil
	}
	var out []kernel.Write
	err := e.readTx(ctx, func(tx store.Tx) error {
		for _, n := range names {
			rec, err := tx.Kernel().KVGet(ctx, taskStateScope, run.Scope+"/"+run.TaskID, n)
			if schema.CodeOf(err) == schema.CodeNotFound {
				continue
			}
			if err != nil {
				return err
			}
			out = append(out, kernel.Write{Channel: n, Value: rec.Value})
		}
		return nil
	})
	return out, err
}

// saveTaskStateTx keeps the carried channels of a thread for the task's
// next run.
func (e *Engine) saveTaskStateTx(ctx context.Context, tx store.Tx, run store.RunRecord, s kernel.State) error {
	for _, n := range e.carriedChannels(run.Definition) {
		v, ok := s.Raw(n)
		if !ok {
			continue
		}
		if err := tx.Kernel().KVPut(ctx, &store.KVRecord{Scope: taskStateScope, Namespace: run.Scope + "/" + run.TaskID, Key: n,
			Value: v, Vector: json.RawMessage("null"), UpdatedAt: e.now()}); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) agentFor(run store.RunRecord) (*agentkit.Agent, error) {
	def := run.Definition
	m, err := e.resolveModel(def.Model)
	if err != nil {
		return nil, err
	}
	// the definition's tools plus those its middleware bundles (memory,
	// skills, task...), all resolved per use and run through runTool
	chain, suppressed := e.chainFor(def)
	var tools []tool.Tool
	seen := map[string]bool{}
	add := func(n string) {
		if !seen[n] && !suppressed[n] {
			seen[n] = true
			tools = append(tools, engineTool{e: e, def: def, name: n})
		}
	}
	// registry tools the definition grants in registry order (as the
	// engine offers them), then those its middleware bundles, then names
	// nothing provides (they answer "unknown tool")
	grant := map[string]bool{}
	for _, n := range def.Tools {
		grant[n] = true
		if n == "task" {
			grant["task_output"] = true
		}
	}
	if len(def.Handoffs) > 0 {
		grant[handoffName] = true
	}
	for _, d := range e.tools.Defs() {
		if grant[d.Name] {
			add(d.Name)
		}
	}
	for _, m := range chain {
		if mt, ok := Unwrap(m).(MiddlewareTools); ok {
			for _, t := range mt.Tools() {
				add(t.Spec().Name)
			}
		}
	}
	for _, n := range def.Tools {
		add(n)
	}
	if grant["task_output"] {
		add("task_output")
	}
	if grant[handoffName] {
		add(handoffName)
	}
	if def.Output != nil {
		tools = append(tools, outputTool{def.Output})
	}
	mws := []agentkit.Middleware{engineBudget{e}, toolGuard{e: e, def: def}, engineOutput{e: e, def: def}}
	if len(chain) > 0 {
		// the definition's runtime middleware (govern config, external
		// middleware) on the engine's task-level state; wrap_tool_call runs
		// in runTool
		mws = append(mws, AsAgentkit(chain, AgentkitOptions{Scope: run.Scope, Definition: def,
			Models: func(n string) (model.Model, bool) {
				rm, err := e.resolveModel(n)
				if err != nil {
					return nil, false
				}
				// the routed model leads; the definition's chain stays behind it
				return engineModel{e: e, def: def, primary: rm, routed: n}, true
			},
			LoadState: func(ctx context.Context) *State {
				ar, _ := kernel.ContextAs[agentRun](ctx)
				return e.loadState(ctx, ar.scope, ar.taskID, ar.runID)
			}, NoToolWrap: true, NoTools: true, Hosted: true,
			History: func(ctx context.Context) []HistoryMessage {
				ar, _ := kernel.ContextAs[agentRun](ctx)
				_, active, _ := e.activeContext(ctx, ar)
				return historyOf(active)
			},
			HistoryEdit: func(ctx context.Context, c *ModelCall) ([]schema.Message, bool, error) {
				ar, _ := kernel.ContextAs[agentRun](ctx)
				run, active, err := e.activeContext(ctx, ar)
				if err != nil {
					return nil, false, err
				}
				activity := e.now()
				if ar.activity != nil {
					activity = *ar.activity
				}
				exit, applied := e.applyHistoryEdit(ctx, ar.scope, ar.runID, run.Version, run, active, chain, c, &activity)
				if exit || !applied {
					return nil, exit, nil
				}
				_, active, err = e.activeContext(ctx, ar)
				var out []schema.Message
				for _, mr := range active {
					out = append(out, mr.Message)
				}
				return out, false, err
			},
			Resolve: func(n string) (tool.Tool, bool) {
				if _, ok := e.toolFor(def, n); ok {
					return engineTool{e: e, def: def, name: n}, true
				}
				return nil, false
			},
			Notes: func(ctx context.Context, notes []MiddlewareNote) {
				ar, _ := kernel.ContextAs[agentRun](ctx)
				e.recordMiddlewareNotes(ar.scope, ar.taskID, ar.runID, notes)
			},
			Timing: func(ctx context.Context, c *ModelCall) {
				ar, _ := kernel.ContextAs[agentRun](ctx)
				c.Scope, c.TaskID, c.RunID = ar.scope, ar.taskID, ar.runID
				e.recordMiddlewareTiming(c)
			}}))
	}
	mws = append(mws, e.cfg.AgentMiddleware...)
	if e.cfg.DefinitionAgentMiddleware != nil {
		mws = append(mws, e.cfg.DefinitionAgentMiddleware(def)...)
	}
	mws = append(mws, offerRecorder{}) // innermost: sees the final request
	return agentkit.New(engineModel{e: e, def: def, primary: m}, agentkit.WithName(def.Name), agentkit.WithSystemPrompt(e.systemPrompt(run)), agentkit.WithTools(tools...),
		agentkit.WithMiddleware(mws...), agentkit.WithMaxSteps(1<<20),
		agentkit.WithCheckpointer(storesaver.New(e.store, agentSaverScope, storesaver.WithoutLeases())),
		agentkit.WithModelSettings(agentkit.ModelSettings{MaxOutputTokens: def.MaxOutputTokens, Temperature: def.Temperature,
			TopP: def.TopP, Stop: def.Stop, Thinking: def.Thinking}),
		agentkit.WithSteering(engineSteer{e}), agentkit.WithCommit(e.projectStep), agentkit.WithoutEffectGuard(),
		// consecutive read-only calls run together (≤ maxParallelReadOnly),
		// every other call alone, in reply order — like preparedGroups
		agentkit.WithToolBatches(func(pending []agentkit.ToolUse) int {
			n := 0
			for _, u := range pending {
				t, ok := e.toolFor(def, u.Name)
				if !ok || t.Spec().Effect != tool.EffectReadOnly || n == maxParallelReadOnly {
					break
				}
				n++
			}
			return max(n, 1)
		}),
		agentkit.WithAfterCommit(e.afterStep))
}

// projectStep writes one agentkit step into the domain tables.
func (e *Engine) projectStep(ctx context.Context, tx store.Tx, c agentkit.Commit) error {
	ar, ok := kernel.ContextAs[agentRun](ctx)
	if !ok {
		return errors.New("runtime: agentkit step without its run")
	}
	for _, w := range c.Writes {
		if w.Channel == compacted.Name() {
			// the engine already wrote the folded context; the thread only
			// caught up (a model step keeps its reply)
			if c.Node == "model" && len(c.Messages) > 0 {
				c.Messages = c.Messages[len(c.Messages)-1:]
			} else {
				c.Messages = nil
			}
			c.Replaced = false
		}
	}
	if e.cfg.EventSink != nil {
		// events reach the sink after the step commits (afterStep)
		buf := &[]schema.Event{}
		e.sinkPend.Store(tx, buf)
		defer e.sinkPend.Delete(tx)
		stepSink.Store(ar.runID, buf)
	}
	cur, err := tx.Runs().Get(ctx, ar.scope, ar.runID)
	if err != nil {
		return err
	}
	if cur.OwnerEpoch != e.epoch {
		return schema.Errorf(schema.CodeStateConflict, "run %s is owned by another engine", ar.runID)
	}
	before := cur
	for _, w := range c.Writes {
		if w.Channel == outputNudged.Name() {
			var name string
			_ = json.Unmarshal(w.Value, &name)
			e.appendEventTx(tx, &schema.Event{Scope: ar.scope, TaskID: ar.taskID, RunID: ar.runID, Type: schema.EventOutputNudged,
				Data: eventData(struct {
					Tool string `json:"tool"`
				}{name})})
			if hk := e.cfg.testHooks; hk != nil && hk.afterOutputNudge != nil {
				if err := hk.afterOutputNudge(); err != nil {
					return err
				}
			}
			continue
		}
		if w.Channel != mwState.Name() {
			continue
		}
		var ws []StateWrite
		if err := json.Unmarshal(w.Value, &ws); err != nil {
			return err
		}
		e.appendStateTx(tx, ar.scope, ar.taskID, ar.runID, ws)
	}
	if c.Replaced {
		// a hook rewrote the history: the new context starts after it
		next, err := e.msgs(tx).NextSeq(ctx, ar.scope, ar.runID)
		if err != nil {
			return err
		}
		cur.ContextStartSeq = next
	}
	for _, sid := range c.Steered {
		inputID := strings.TrimPrefix(sid, steerMsgPrefix)
		if _, err := tx.Inputs().UpdateStatus(ctx, ar.scope, inputID, []string{store.InputAccepted}, store.InputApplied); err != nil {
			return err
		}
		e.appendEventTx(tx, &schema.Event{Scope: ar.scope, TaskID: ar.taskID, RunID: ar.runID, Type: schema.EventInputApplied,
			Data: eventData(inputData{InputID: inputID, Mode: store.InputSteer})})
	}
	replyModel, replySeq := "", int64(0)
	var stored []store.MessageRecord
	if c.Node == "tools" && c.Call != nil {
		// results of one reply's calls share the user message after it
		if stored, err = e.msgs(tx).List(ctx, ar.scope, ar.runID); err != nil {
			return err
		}
		if n := len(stored); n >= 2 && onlyResults(stored[n-1].Message) && proposes(stored[n-2].Message, c.Call.ID) && len(c.Messages) == 1 {
			if err := e.msgs(tx).AppendBlocks(ctx, ar.scope, ar.runID, stored[n-1].Seq, c.Messages[0].Content); err != nil {
				return err
			}
			c.Messages = nil
		}
		stored = nil
	}
	if c.Node != "tools" && !c.Replaced {
		if stored, err = e.msgs(tx).List(ctx, ar.scope, ar.runID); err != nil {
			return err
		}
	}
	for _, msg := range c.Messages {
		if i := slices.IndexFunc(stored, func(r store.MessageRecord) bool { return r.Message.ID == msg.ID }); i >= 0 {
			// input joined a stored message: append its new blocks
			if extra := msg.Content[min(len(stored[i].Message.Content), len(msg.Content)):]; len(extra) > 0 {
				if err := e.msgs(tx).AppendBlocks(ctx, ar.scope, ar.runID, stored[i].Seq, extra); err != nil {
					return err
				}
			}
			continue
		}
		seq, err := e.msgs(tx).NextSeq(ctx, ar.scope, ar.runID)
		if err != nil {
			return err
		}
		if err := e.msgs(tx).Append(ctx, &store.MessageRecord{RunID: ar.runID, Seq: seq, Message: msg}); err != nil {
			return err
		}
		if c.Node == "model" && msg.Role == schema.RoleAssistant {
			replySeq = seq
			md := messageData{MessageID: msg.ID, Seq: seq, StopReason: msg.StopReason, Usage: msg.Usage}
			if v, ok := turnMetas.LoadAndDelete(ar.runID); ok {
				tm := v.(turnMeta)
				replyModel = tm.model
				md.Model, md.StartedAt, md.DurationMS = tm.model, tm.start.UTC().Format(time.RFC3339Nano), tm.duration.Milliseconds()
				md.FallbackFrom, md.FallbackReason = tm.fbFrom, tm.fbReason
			}
			e.appendEventTx(tx, &schema.Event{Scope: ar.scope, TaskID: ar.taskID, RunID: ar.runID, Type: schema.EventMessageCompleted, Data: eventData(md)})
		}
	}
	if c.Node == "tools" && c.Call != nil && c.Result != nil {
		if err := e.recordCallTx(ctx, tx, cur, *c.Call, *c.Result); err != nil {
			return err
		}
		if u := c.Result.Usage; u != nil {
			// a child run's usage (task) folds into this run
			cur.Usage.InputTokens += u.InputTokens
			cur.Usage.OutputTokens += u.OutputTokens
			cur.Usage.CacheReadTokens += u.CacheReadTokens
			cur.Usage.CacheWriteTokens += u.CacheWriteTokens
			cur.Usage.ReasoningTokens += u.ReasoningTokens
			cur.Usage.Known = cur.Usage.Known && u.Known
		}
		e.appendEventTx(tx, &schema.Event{Scope: ar.scope, TaskID: ar.taskID, RunID: ar.runID, Type: schema.EventToolCompleted,
			Data: eventData(toolData{CallID: c.Call.ID, Name: c.Call.Name, IsError: c.Result.IsError})})
	}
	if ar.activity != nil {
		e.accActive(&cur, ar.activity)
	}
	if c.Node == "model" {
		m := c.Messages[len(c.Messages)-1]
		cur.Usage.Known = cur.Usage.Known && m.Usage != nil && m.Usage.Known
		if !cur.Usage.Known && e.markUsageUnknown(cur.ID) {
			// token budgets cannot be checked while usage is unknown: say so once
			e.appendEventTx(tx, &schema.Event{Scope: ar.scope, TaskID: ar.taskID, RunID: ar.runID, Type: schema.EventBudgetUpdated,
				Data: eventData(struct {
					UsageUnknown bool `json:"usage_unknown"`
				}{true})})
		}
		if m.Usage != nil {
			cur.Usage.InputTokens += m.Usage.InputTokens
			cur.Usage.OutputTokens += m.Usage.OutputTokens
			cur.Usage.CacheReadTokens += m.Usage.CacheReadTokens
			cur.Usage.CacheWriteTokens += m.Usage.CacheWriteTokens
			cur.Usage.ReasoningTokens += m.Usage.ReasoningTokens
		}
		cur.Turn++
		if cur.Turn == 1 {
			// committed with the first turn: exactly once per run
			if info, ok := e.chainInfoFor(cur.Definition); ok {
				e.logLint(info.Warnings)
				e.appendEventTx(tx, &schema.Event{Scope: ar.scope, TaskID: ar.taskID, RunID: ar.runID, Type: schema.EventMiddlewareChain, Data: eventData(info)})
			}
		}
		// the context manifest of this model call
		if err := tx.Manifests().Insert(ctx, &store.ManifestRecord{Scope: ar.scope, RunID: ar.runID, Turn: cur.Turn, Kind: "model",
			Model: replyModel, ContextStartSeq: cur.ContextStartSeq, LastSeq: replySeq - 1, MessageCount: int(max(0, replySeq-cur.ContextStartSeq)),
			ActualInputTokens: actualInput(m.Usage), StrategyVersion: compactStrategyVersion, CreatedAt: e.now()}); err != nil {
			return err
		}
	}
	cur.UpdatedAt = e.now()
	return e.updateRunTx(ctx, tx, &cur, before)
}

// updateRunTx writes the step's changes to the run row; when a parallel
// step committed first (version conflict) it re-reads the row and applies
// the same deltas again (READ COMMITTED stores see the newer row).
func (e *Engine) updateRunTx(ctx context.Context, tx store.Tx, cur *store.RunRecord, before store.RunRecord) error {
	for try := 0; ; try++ {
		err := tx.Runs().Update(ctx, cur, cur.Version)
		if err == nil || schema.CodeOf(err) != schema.CodeStateConflict || try >= 5 {
			return err
		}
		fresh, gerr := tx.Runs().Get(ctx, cur.Scope, cur.ID)
		if gerr != nil {
			return gerr
		}
		if fresh.OwnerEpoch != e.epoch {
			return err
		}
		fresh.Turn += cur.Turn - before.Turn
		fresh.ActiveTime += cur.ActiveTime - before.ActiveTime
		fresh.Usage.InputTokens += cur.Usage.InputTokens - before.Usage.InputTokens
		fresh.Usage.OutputTokens += cur.Usage.OutputTokens - before.Usage.OutputTokens
		fresh.Usage.CacheReadTokens += cur.Usage.CacheReadTokens - before.Usage.CacheReadTokens
		fresh.Usage.CacheWriteTokens += cur.Usage.CacheWriteTokens - before.Usage.CacheWriteTokens
		fresh.Usage.ReasoningTokens += cur.Usage.ReasoningTokens - before.Usage.ReasoningTokens
		fresh.Usage.Known = fresh.Usage.Known && cur.Usage.Known
		if cur.ContextStartSeq != before.ContextStartSeq {
			fresh.ContextStartSeq = cur.ContextStartSeq
		}
		fresh.UpdatedAt = cur.UpdatedAt
		*cur = fresh
	}
}

// recordCallTx keeps the tool_calls row of a finished call (created here,
// or the approval row's call settled).
func (e *Engine) recordCallTx(ctx context.Context, tx store.Tx, run store.RunRecord, u agentkit.ToolUse, res tool.Result) error {
	if v, ok := resultRefs.Load(u.ID); ok {
		for _, ref := range v.([]string) {
			if err := tx.BlobRefs().Register(ctx, run.Scope, run.ID, ref); err != nil {
				return err
			}
		}
		defer resultRefs.Delete(u.ID)
	}
	status := store.CallSucceeded
	if _, denied := deniedCalls.LoadAndDelete(u.ID); denied {
		status = store.CallDenied // policy, a hook or the reviewer refused it
	} else if res.IsError {
		status = store.CallFailed
	}
	call, err := tx.Calls().Get(ctx, run.Scope, u.ID)
	if err == nil {
		if call.Status == store.CallDenied {
			return nil // the reviewer's denial stays the record
		}
		call.Status, call.Result, call.UpdatedAt = status, &res, e.now()
		return tx.Calls().Update(ctx, &call)
	}
	if schema.CodeOf(err) != schema.CodeNotFound {
		return err
	}
	idx, err := e.callIdx(ctx, tx, run.Scope, run.ID, u.ID)
	if err != nil {
		return err
	}
	rec := store.CallRecord{Scope: run.Scope, RunID: run.ID, Turn: run.Turn, Idx: idx, CallID: u.ID, Name: u.Name, Input: u.Input,
		ArgsHash: hashJSON(u.Input), Status: status, Attempt: 1, Result: &res, UpdatedAt: e.now()}
	if t, ok := e.tools.Get(u.Name); ok {
		rec.Effect, rec.Idempotent = t.Spec().Effect, t.Spec().Idempotent
	}
	return tx.Calls().Insert(ctx, &rec)
}

// proposes reports whether m carries tool_use callID.
func proposes(m schema.Message, callID string) bool {
	return slices.ContainsFunc(m.Content, func(b schema.Block) bool { return b.Type == schema.BlockToolUse && b.ToolCallID == callID })
}

// callIdx is a call's position among the tool_use blocks of the stored
// assistant message proposing it (the tool_calls key with run and turn).
func (e *Engine) callIdx(ctx context.Context, tx store.Tx, scope, runID, callID string) (int, error) {
	msgs, err := e.msgs(tx).List(ctx, scope, runID)
	if err != nil {
		return 0, err
	}
	for i := len(msgs) - 1; i >= 0; i-- {
		n := 0
		for _, b := range msgs[i].Message.Content {
			if b.Type != schema.BlockToolUse {
				continue
			}
			if b.ToolCallID == callID {
				return n, nil
			}
			n++
		}
	}
	return 0, nil
}

// parkApprovalsTx turns the thread's approval interrupts into the
// engine's pending call + approval rows (so Decide, pending lists and
// approval TTLs work unchanged).
func (e *Engine) parkApprovalsTx(ctx context.Context, tx store.Tx, run store.RunRecord, reqs map[string]agentkit.ApprovalRequest) error {
	ttl := run.Definition.Policy.ApprovalTTL
	if ttl <= 0 {
		ttl = policy.DefaultApprovalTTL
	}
	for _, req := range reqs {
		if _, err := tx.Calls().Get(ctx, run.Scope, req.CallID); err == nil {
			continue
		} else if schema.CodeOf(err) != schema.CodeNotFound {
			return err
		}
		idx, err := e.callIdx(ctx, tx, run.Scope, run.ID, req.CallID)
		if err != nil {
			return err
		}
		call := store.CallRecord{Scope: run.Scope, RunID: run.ID, Turn: run.Turn, Idx: idx, CallID: req.CallID, Name: req.Tool, Input: req.Args,
			ArgsHash: hashJSON(req.Args), Status: store.CallAwaitingApproval, Attempt: 1, UpdatedAt: e.now()}
		if t, ok := e.tools.Get(req.Tool); ok {
			call.Effect, call.Idempotent = t.Spec().Effect, t.Spec().Idempotent
		}
		if err := tx.Calls().Insert(ctx, &call); err != nil {
			return err
		}
		expires := e.now().Add(ttl)
		if err := tx.Approvals().Create(ctx, &store.ApprovalRecord{Scope: run.Scope, CallID: call.CallID, RunID: run.ID,
			ArgsHash: call.ArgsHash, Decision: store.ApprovalPending, Version: 1, ExpiresAt: &expires}); err != nil {
			return err
		}
		e.appendEventTx(tx, &schema.Event{Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID, Type: schema.EventToolProposed,
			Data: eventData(toolData{CallID: call.CallID, Name: call.Name})})
		e.appendEventTx(tx, &schema.Event{Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID, Type: schema.EventApprovalRequested,
			Data: eventData(approvalData{CallID: call.CallID, Name: call.Name, Reason: req.Description})})
	}
	return nil
}

// decisionsFor answers a thread's pending approvals from the settled call
// rows (approved → approve, with the reviewer's edit; denied → reject with
// the stored denial); ok is false while any is still undecided.
func (e *Engine) decisionsFor(ctx context.Context, scope string, interrupts []kernel.PendingInterrupt) (agentkit.Input, bool, error) {
	reqs := agentkit.Requests(&agentkit.Result{Interrupts: interrupts})
	answers := map[string]any{}
	for _, it := range interrupts {
		req, ok := reqs[it.ID]
		if !ok {
			answers[it.ID] = true // a parked js_eval: its approvals are settled
			continue
		}
		var call store.CallRecord
		if err := e.readTx(ctx, func(tx store.Tx) (gerr error) { call, gerr = tx.Calls().Get(ctx, scope, req.CallID); return }); err != nil {
			return nil, false, err
		}
		switch call.Status {
		case store.CallPrepared, store.CallSucceeded, store.CallFailed:
			if call.Note == noteEditedByReviewer {
				answers[it.ID] = agentkit.Decision{Type: agentkit.Edit, Args: call.Input}
			} else {
				answers[it.ID] = agentkit.Decision{Type: agentkit.Approve}
			}
		case store.CallDenied:
			msg := ""
			if call.Result != nil {
				msg = textOfResult(*call.Result)
			}
			answers[it.ID] = agentkit.Decision{Type: agentkit.Reject, Message: msg}
		default:
			return nil, false, nil // still undecided
		}
	}
	return kernel.ResumeEach(answers), true, nil
}

func textOfResult(r tool.Result) string {
	var b []byte
	for _, bl := range r.Content {
		b = append(b, bl.Text...)
	}
	return string(b)
}

// stepSink holds a run's events of the step being committed for the
// EventSink (the last attempt's buffer wins).
var stepSink sync.Map // run id → *[]schema.Event

// afterStep runs once a step committed: the sink gets its events and
// watchers see them at once.
func (e *Engine) afterStep(ctx context.Context, _ agentkit.Commit) {
	ar, ok := kernel.ContextAs[agentRun](ctx)
	if !ok {
		return
	}
	if v, ok := stepSink.LoadAndDelete(ar.runID); ok {
		for _, ev := range *v.(*[]schema.Event) {
			e.cfg.EventSink(ev.Scope, ev)
		}
	}
	e.publishRunEvents(ar.scope, ar.runID)
}

// invokeAgent runs the thread to its next stop like Agent.Invoke and
// records the notes agentkit middleware streams (agentkit.EmitNote) as
// middleware.applied events.
func (e *Engine) invokeAgent(ctx context.Context, a *agentkit.Agent, thread string, in agentkit.Input, inv agentkit.InvokeOption, scope, taskID, runID string) (*agentkit.Result, error) {
	var notes []MiddlewareNote
	for ev, err := range a.Stream(ctx, thread, in, inv) {
		if err != nil {
			e.recordMiddlewareNotes(scope, taskID, runID, notes)
			return nil, err
		}
		if ev.Kind != agentkit.EventCustom || len(ev.Path) > 0 {
			continue
		}
		var n struct {
			Note *agentkit.Note `json:"middleware_note"`
		}
		if json.Unmarshal(ev.Custom, &n) == nil && n.Note != nil {
			decision := DecisionNote
			if n.Note.Denied != "" {
				decision = DecisionDenied
			}
			notes = append(notes, MiddlewareNote{Middleware: n.Note.Middleware, Hook: n.Note.Hook, Note: n.Note.Note, Decision: decision})
		}
	}
	e.recordMiddlewareNotes(scope, taskID, runID, notes)
	snap, err := a.State(ctx, thread)
	if err != nil {
		return nil, err
	}
	return &agentkit.Result{Thread: thread, Messages: agentkit.Messages.Get(snap.State), Interrupts: snap.Interrupts, State: snap.State}, nil
}

// agentkitWorker drives a claimed agent run on its agentkit thread.
func (e *Engine) agentkitWorker(ctx context.Context, scope, runID string) {
	var run store.RunRecord
	var msgs []store.MessageRecord
	if err := e.readTx(ctx, func(tx store.Tx) (err error) {
		if run, err = tx.Runs().Get(ctx, scope, runID); err != nil {
			return err
		}
		msgs, err = e.msgs(tx).List(ctx, scope, runID)
		return err
	}); err != nil {
		e.log.Error("agentkit worker read", "run", runID, "err", err)
		return
	}
	a, err := e.agentFor(run)
	if err != nil {
		e.failRun(scope, runID, err)
		return
	}
	thread := scope + "/" + runID
	in := agentkit.Continue()
	snap, serr := a.State(ctx, thread)
	if serr == nil && len(snap.Interrupts) == 0 && len(snap.Next) == 0 {
		// the thread ended and the run was queued again (a sub-agent's
		// notification, ...): a new round folds the queued input in
		in = kernel.Values()
	}
	if serr == nil && len(snap.Interrupts) > 0 {
		var ready bool
		if in, ready, err = e.decisionsFor(ctx, scope, snap.Interrupts); err != nil || !ready {
			if err != nil {
				e.failRun(scope, runID, err)
			}
			return
		}
	}
	if errors.Is(serr, kernel.ErrNoThread) {
		// a new thread starts from the run's active context in the tables;
		// a context ending in proposed tool calls resumes right after the
		// model step, so those calls run (or wait) from their records
		var hist []schema.Message
		for _, mr := range msgs {
			if mr.Seq >= run.ContextStartSeq {
				hist = append(hist, mr.Message)
			}
		}
		// agentkit middleware state carried over from the task's earlier runs
		carried, err := e.loadTaskState(ctx, run)
		if err != nil {
			e.failRun(scope, runID, err)
			return
		}
		seed := append([]kernel.Write{agentkit.Messages.Set(hist)}, carried...)
		if n := len(hist); n > 0 && hist[n-1].Role == schema.RoleAssistant && len(agentkit.PendingToolUses(hist)) > 0 {
			if _, err := a.Graph().UpdateState(ctx, kernel.Thread(thread), "model", seed...); err != nil {
				e.failRun(scope, runID, err)
				return
			}
		} else {
			in = kernel.Values(seed...)
		}

	}
	activity := e.now()
	ctx = WithPrincipal(ctx, run.Principal) // tools act for the run's principal
	inv := agentkit.WithContext(agentRun{scope: scope, taskID: run.TaskID, runID: runID, activity: &activity})
	res, err := e.invokeAgent(ctx, a, thread, in, inv, scope, run.TaskID, runID)
	// a step whose transaction conflicted was not recorded: run it again
	for try := 0; err != nil && schema.CodeOf(err) == schema.CodeStateConflict && try < 3 && ctx.Err() == nil; try++ {
		res, err = e.invokeAgent(ctx, a, thread, agentkit.Continue(), inv, scope, run.TaskID, runID)
	}
	if e.ctx.Err() != nil {
		return // closing: the run stays for recovery
	}
	if err != nil {
		if errors.Is(err, errRunEnded) {
			e.publishRunEvents(scope, runID)
			return
		}
		if ctx.Err() != nil {
			e.cancelRun(scope, runID)
			return
		}
		e.failRun(scope, runID, err)
		return
	}
	if _, hit := budgetHit.Lookup(res.State); hit && !res.Interrupted() {
		var version int64
		if err := e.readTx(ctx, func(tx store.Tx) error {
			cur, err := tx.Runs().Get(ctx, scope, runID)
			version = cur.Version
			return err
		}); err != nil {
			e.failRun(scope, runID, err)
			return
		}
		e.wrapUpTurn(ctx, scope, runID, version, &activity)
		e.publishRunEvents(scope, runID)
		return
	}
	var fx finalizeEffects
	err = e.transact(ctx, func(tx store.Tx) error {
		cur, err := tx.Runs().Get(ctx, scope, runID)
		if err != nil {
			return err
		}
		e.accActive(&cur, &activity)
		if res.Interrupted() {
			if err := e.parkApprovalsTx(ctx, tx, cur, agentkit.Requests(res)); err != nil {
				return err
			}
			e.setStatusTx(tx, &cur, store.RunWaiting, store.WaitApproval, fmt.Sprintf("%d call(s) await approval", len(res.Interrupts)))
			cur.UpdatedAt = e.now()
			return tx.Runs().Update(ctx, &cur, cur.Version)
		}
		if err := e.saveTaskStateTx(ctx, tx, cur, res.State); err != nil {
			return err
		}
		if h, ok := handoffChannel.Lookup(res.State); ok {
			return e.handoffTx(ctx, tx, &cur, h, &fx)
		}
		if end, ok := runEndChannel.Lookup(res.State); ok {
			if end.Finalized {
				return nil // the run already ended (compaction)
			}
			if end.Error != nil {
				return e.finalizeTx(ctx, tx, &cur, store.RunFailed, end.Result, end.Error, &fx)
			}
			cur.Output = end.Output
			return e.finalizeTx(ctx, tx, &cur, store.RunSucceeded, end.Result, nil, &fx)
		}
		// background sub-agents still running: wait for them (bgwait.go)
		if n, err := activeChildrenTx(ctx, tx, scope, runID); err != nil {
			return err
		} else if n > 0 {
			e.setStatusTx(tx, &cur, store.RunWaiting, store.WaitSubagents, fmt.Sprintf("%d background sub-agent(s) running", n))
			cur.UpdatedAt = e.now()
			return tx.Runs().Update(ctx, &cur, cur.Version)
		}
		return e.finalizeTx(ctx, tx, &cur, store.RunSucceeded, res.Text(), nil, &fx)
	})
	if err != nil {
		e.failRun(scope, runID, err)
		return
	}
	e.applyFinalizeEffects(&fx)
	e.publishRunEvents(scope, runID)
}
