package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/hooks"
	"github.com/threads3/threads3/instructions"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/store"
	"github.com/threads3/threads3/tool"
)

// Submit creates a task run. Requests deduplicate on RequestID via
// request_keys (T01): a repeat with the same payload returns the stored
// RunRef; a different payload fails with state_conflict.
func (e *Engine) Submit(ctx context.Context, req SubmitRequest) (RunRef, error) {
	scope := ScopeOf(ctx)
	if len(req.Input) == 0 {
		return RunRef{}, schema.Errorf(schema.CodeInvalidInput, "submit: empty input")
	}
	if req.Fork != nil && req.TaskID != "" {
		return RunRef{}, schema.Errorf(schema.CodeInvalidInput, "submit: a fork starts a new task")
	}
	if r := req.Definition.OnRefusal; r != "" && r != "fail" {
		return RunRef{}, schema.Errorf(schema.CodeInvalidInput, "on_refusal must be empty or \"fail\", got %q", r)
	}
	if err := req.Definition.Compaction.Validate(); err != nil {
		return RunRef{}, schema.Errorf(schema.CodeInvalidInput, "submit: %v", err)
	}
	if len(req.Principal) > maxPrincipal || len(PrincipalOf(ctx)) > maxPrincipal {
		return RunRef{}, schema.Errorf(schema.CodeInvalidInput, "principal exceeds %d bytes", maxPrincipal)
	}
	if f := req.Fork; f != nil && f.Interrupt {
		// fork from a run still working: stop it first (only once the
		// request itself is known to be valid)
		var active bool
		if err := e.readTx(ctx, func(tx store.Tx) error {
			r, err := tx.Runs().Get(ctx, scope, f.RunID)
			active = err == nil && !store.TerminalRun(r.Status)
			return err
		}); err != nil {
			return RunRef{}, err
		}
		if active {
			if err := e.Cancel(ctx, f.RunID); err != nil {
				return RunRef{}, err
			}
			wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			_, err := e.WaitTerminal(wctx, f.RunID)
			cancel()
			if err != nil {
				return RunRef{}, schema.Errorf(schema.CodeStateConflict, "fork: the source run did not stop in time")
			}
		}
	}
	if req.Principal != "" {
		ctx = WithPrincipal(ctx, req.Principal)
	}
	if err := e.checkPromptSubmit(ctx, req.Definition, req.TaskID, req.Input); err != nil {
		return RunRef{}, err
	}
	if req.Multitask != "" && req.Multitask != MultitaskReject {
		if ref, handled, err := e.submitMultitask(ctx, req); handled || err != nil {
			return ref, err
		}
	}
	requestID := req.RequestID
	if requestID == "" {
		requestID = id.New("req")
	}
	bodyHash := hashJSON(struct {
		TaskID string           `json:"task_id"`
		Def    agent.Definition `json:"definition"`
		Input  []schema.Block   `json:"input"`
		Fork   *ForkFrom        `json:"fork,omitempty"`
	}{req.TaskID, req.Definition.Normalize(), req.Input, req.Fork})

	var ref RunRef
	err := e.transact(ctx, func(tx store.Tx) error {
		if rec, ok, err := tx.Requests().Check(ctx, scope, "submit", requestID); err != nil {
			return err
		} else if ok {
			if rec.BodyHash != bodyHash {
				return schema.Errorf(schema.CodeStateConflict,
					"request %s reused with different payload", requestID)
			}
			return json.Unmarshal(rec.Response, &ref)
		}
		taskID := req.TaskID
		if taskID == "" {
			taskID = id.New("task")
		}
		if _, err := tx.Tasks().Ensure(ctx, scope, taskID); err != nil {
			return err
		}
		run, err := e.createRunTxFrom(ctx, tx, scope, taskID, req.Definition, req.Input,
			req.ParentRunID, req.ParentCallID, req.Fork, req.continueFrom)
		if err != nil {
			return err
		}
		ref = RunRef{TaskID: taskID, RunID: run.ID}
		resp := eventData(ref)
		return tx.Requests().Put(ctx, &store.RequestRecord{
			Scope: scope, Route: "submit", Key: requestID,
			BodyHash: bodyHash, Response: resp,
		})
	})
	if err != nil {
		return RunRef{}, err
	}
	e.publishRunEvents(scope, ref.RunID)
	if req.TaskID == "" && req.Fork == nil {
		e.runLifecycle(ctx, hooks.EventSessionStart,
			hooks.Input{RunID: ref.RunID, TaskID: ref.TaskID, Workdir: req.Definition.Workdir})
	}
	e.notify()
	return ref, nil
}

// createRunTx creates a queued run in tx, copies the previous terminal
// run's messages when continuing a task, appends the input as a user
// message and emits run.created. An active run on the task fails the
// whole transaction with task_busy.
//
// On a task's first run (no previous run) configured project
// instructions are prepended to the input as <project_instructions>
// text blocks so they persist with the messages and reproduce on every
// subsequent model call.
func (e *Engine) createRunTx(ctx context.Context, tx store.Tx, scope, taskID string, def agent.Definition, input []schema.Block, parentRunID, parentCallID string, fork *ForkFrom) (store.RunRecord, error) {
	return e.createRunTxFrom(ctx, tx, scope, taskID, def, input, parentRunID, parentCallID, fork, "")
}

// maxPrincipal bounds SubmitRequest.Principal (MySQL VARCHAR(255)).
const maxPrincipal = 255

// createRunTxFrom is createRunTx continuing from a chosen terminal run of
// the task (rollback) instead of its latest; "-" starts without context.
// The run's principal is PrincipalOf(ctx), else the parent run's, else
// the task's latest run's.
func (e *Engine) createRunTxFrom(ctx context.Context, tx store.Tx, scope, taskID string, def agent.Definition, input []schema.Block, parentRunID, parentCallID string, fork *ForkFrom, continueFrom string) (store.RunRecord, error) {
	if _, err := e.checkWorkdir(def.Workdir); err != nil {
		return store.RunRecord{}, err
	}
	now := e.now()
	def = def.Normalize()
	if o := def.Output; o != nil {
		if !outputNameRe.MatchString(o.Name) {
			return store.RunRecord{}, schema.Errorf(schema.CodeInvalidInput,
				"output name %q must match ^[a-zA-Z0-9_-]{1,64}$", o.Name)
		}
		if e.tools != nil {
			if _, ok := e.tools.Get(o.Name); ok {
				return store.RunRecord{}, schema.Errorf(schema.CodeInvalidInput,
					"output name %q collides with a registered tool", o.Name)
			}
		}
		if err := validateOutputSpecSchema(o); err != nil {
			return store.RunRecord{}, err
		}
	}
	// read_blob is automatically available on every tool-bearing
	// definition while a blob store is configured (it is registered by
	// New as well). Definitions declaring no tools stay tool-free —
	// read_blob only exists to page through tool-produced blobs.
	if e.cfg.Blobs != nil && len(def.Tools) > 0 &&
		!contains(def.Tools, "read_blob") {
		def.Tools = append(def.Tools, "read_blob")
	}
	run := store.RunRecord{
		Scope: scope, ID: id.New("run"), TaskID: taskID,
		Status: store.RunQueued, Version: 1,
		ParentRunID: parentRunID, ParentCallID: parentCallID,
		Definition: def, DefinitionDigest: def.Digest(),
		Principal: PrincipalOf(ctx),
		Usage:     schema.Usage{Known: true},
		CreatedAt: now, UpdatedAt: now,
	}
	if run.Principal == "" {
		if parentRunID != "" {
			if p, err := tx.Runs().Get(ctx, scope, parentRunID); err == nil {
				run.Principal = p.Principal
			}
		} else if latest, ok, err := tx.Runs().LatestByTask(ctx, scope, taskID); err != nil {
			return run, err
		} else if ok {
			run.Principal = latest.Principal
		}
	}
	// host-trusted placeholders (e.g. the caller's identity) bind to the
	// run's principal before the definition is persisted
	if bind := e.cfg.BindDefinition; bind != nil {
		def = bind(scope, run.Principal, def).Normalize()
		run.Definition, run.DefinitionDigest = def, def.Digest()
	}
	// Copy context from the previous (terminal) run of the task.
	var prevStart int64
	var carry []store.MessageRecord // messages copied into the new run
	if fork != nil {
		var err error
		// A graph-step fork seeds state, not messages; messages are
		// still copied when BeforeSeq is also given.
		if fork.GraphStep == "" || fork.BeforeSeq != 0 {
			if carry, err = e.forkPrefix(ctx, tx, scope, *fork); err != nil {
				return run, err
			}
		}
	} else if continueFrom != "" {
		// rollback: the latest run must be terminal (no active run), the
		// context comes from the chosen earlier run (or none)
		if latest, ok, err := tx.Runs().LatestByTask(ctx, scope, taskID); err != nil {
			return run, err
		} else if ok && !store.TerminalRun(latest.Status) {
			return run, schema.Errorf(schema.CodeTaskBusy, "task %s has an active run", taskID)
		}
		if continueFrom != "-" {
			prev, err := tx.Runs().Get(ctx, scope, continueFrom)
			if err != nil {
				return run, err
			}
			if prev.TaskID != taskID || !store.TerminalRun(prev.Status) {
				return run, schema.Errorf(schema.CodeInvalidInput, "rollback target is not a finished run of the task")
			}
			run.PreviousRunID = prev.ID
			prevStart = prev.ContextStartSeq
		}
	} else if prev, ok, err := tx.Runs().LatestByTask(ctx, scope, taskID); err != nil {
		return run, err
	} else if ok && store.TerminalRun(prev.Status) {
		run.PreviousRunID = prev.ID
		prevStart = prev.ContextStartSeq
	}
	// The history a fork copies already carries its instruction and
	// memory blocks; a fork with nothing copied starts like a first run.
	firstRun := run.PreviousRunID == "" && len(carry) == 0
	// First run of a task: prepend instruction files to the input.
	var instrFiles []instructions.File
	if firstRun && e.cfg.Instructions != nil {
		files, ferr := e.cfg.Instructions()
		if ferr != nil {
			e.log.Warn("instructions load failed", "err", ferr)
		} else {
			instrFiles = files
		}
	}
	var prefix []schema.Block
	for _, f := range instrFiles {
		prefix = append(prefix, schema.Block{
			Type: schema.BlockText, Source: schema.SourceInstructions, Text: instructions.Wrap(f)})
	}
	// Middleware seeds (the memory capability's <memories> snapshot, ...)
	// follow the instruction blocks on a task's first run only.
	if firstRun {
		prefix = append(prefix, e.seedContext(WithPrincipal(ctx, run.Principal), run.Definition)...)
	}
	if len(prefix) > 0 {
		input = append(prefix, input...)
	}
	if err := tx.Runs().Create(ctx, &run); err != nil {
		return run, err
	}
	seq := int64(1)
	var lastRole schema.Role
	var uncovered []string // tool_use ids missing their tool_result
	if run.PreviousRunID != "" || len(carry) > 0 {
		prevMsgs := carry
		if run.PreviousRunID != "" {
			var err error
			if prevMsgs, err = e.msgs(tx).List(ctx, scope, run.PreviousRunID); err != nil {
				return run, err
			}
		}
		for _, m := range prevMsgs {
			// Only the previous run's active context carries over.
			if m.Seq < prevStart {
				continue
			}
			m.RunID = run.ID
			m.Seq = seq
			if err := e.msgs(tx).Append(ctx, &m); err != nil {
				return run, err
			}
			seq++
			lastRole = m.Message.Role
			// Track tool_use coverage: an assistant message's tool_use
			// ids are pending until a following user message carries
			// their tool_result blocks.
			for _, b := range m.Message.Content {
				switch b.Type {
				case schema.BlockToolUse:
					if !contains(uncovered, b.ToolCallID) {
						uncovered = append(uncovered, b.ToolCallID)
					}
				case schema.BlockToolResult:
					uncovered = removeID(uncovered, b.ToolCallID)
				}
			}
		}
	}
	// A crashed/cancelled run may end with tool_use blocks that never
	// got results; close them with synthetic is_error results so the
	// copied history is provider-valid.
	if len(uncovered) > 0 {
		var blocks []schema.Block
		for _, callID := range uncovered {
			blocks = append(blocks, schema.Block{
				Type: schema.BlockToolResult, ToolCallID: callID,
				IsError: true,
				Content: []schema.Block{{Type: schema.BlockText,
					Text: "interrupted: run ended before this tool completed"}},
			})
		}
		if err := e.msgs(tx).Append(ctx, &store.MessageRecord{
			RunID: run.ID, Seq: seq,
			Message: schema.Message{ID: id.New("msg"), Role: schema.RoleUser,
				Content: blocks, CreatedAt: now},
		}); err != nil {
			return run, err
		}
		seq++
		lastRole = schema.RoleUser
	}
	// Fold the new input into a trailing user message rather than
	// appending a second consecutive user message.
	if lastRole == schema.RoleUser {
		if err := e.msgs(tx).AppendBlocks(ctx, scope, run.ID,
			seq-1, input); err != nil {
			return run, err
		}
	} else {
		if err := e.msgs(tx).Append(ctx, &store.MessageRecord{
			RunID: run.ID, Seq: seq,
			Message: schema.Message{
				ID: id.New("msg"), Role: schema.RoleUser, Content: input,
				CreatedAt: now,
			},
		}); err != nil {
			return run, err
		}
	}
	type instrRef struct {
		Path   string `json:"path"`
		SHA256 string `json:"sha256"`
	}
	var instrs []instrRef
	for _, f := range instrFiles {
		instrs = append(instrs, instrRef{Path: f.Path, SHA256: f.Digest})
	}
	var graphDigest string
	if def.Graph != "" {
		if g, err := e.graphByName(def.Graph); err == nil {
			graphDigest = g.Digest()
		}
	}
	if fork != nil && fork.GraphStep != "" {
		if err := e.forkGraphSeed(ctx, tx, scope, run, *fork); err != nil {
			return run, err
		}
	}
	if err := e.appendEventTx(tx, &schema.Event{
		Scope: scope, TaskID: taskID, RunID: run.ID,
		Type: schema.EventRunCreated,
		Data: eventData(struct {
			Agent            string     `json:"agent"`
			DefinitionDigest string     `json:"definition_digest"`
			PreviousRunID    string     `json:"previous_run_id,omitempty"`
			ParentRunID      string     `json:"parent_run_id,omitempty"`
			ParentCallID     string     `json:"parent_call_id,omitempty"`
			Instructions     []instrRef `json:"instructions,omitempty"`
			Graph            string     `json:"graph,omitempty"`
			GraphDigest      string     `json:"graph_digest,omitempty"`
		}{run.Definition.Name, run.DefinitionDigest, run.PreviousRunID,
			run.ParentRunID, run.ParentCallID, instrs,
			def.Graph, graphDigest}),
	}); err != nil {
		return run, err
	}
	return run, nil
}

// Steer injects input into an active run; it is rejected for draining and
// terminal runs and deduplicated by InputID.
func (e *Engine) Steer(ctx context.Context, in SteerInput) error {
	scope := ScopeOf(ctx)
	if len(in.Content) == 0 {
		return schema.Errorf(schema.CodeInvalidInput, "steer: empty content")
	}
	inputID := in.InputID
	if inputID == "" {
		inputID = id.New("in")
	}
	err := e.transact(ctx, func(tx store.Tx) error {
		run, err := tx.Runs().Get(ctx, scope, in.RunID)
		if err != nil {
			return err
		}
		if store.TerminalRun(run.Status) || run.Status == store.RunDraining {
			return schema.Errorf(schema.CodeStateConflict,
				"run %s cannot be steered (status %s)", in.RunID, run.Status)
		}
		rec := &store.InputRecord{
			Scope: scope, ID: inputID, TaskID: run.TaskID,
			TargetRun:   run.ID,
			Mode:        store.InputSteer,
			Status:      store.InputAccepted,
			PayloadHash: hashJSON(in.Content),
			Content:     in.Content,
			CreatedAt:   e.now(),
		}
		if _, dup, err := tx.Inputs().Insert(ctx, rec); err != nil {
			return err
		} else if dup {
			return nil // idempotent retry (a different payload is a conflict)
		}
		return e.appendEventTx(tx, &schema.Event{
			Scope: scope, TaskID: run.TaskID, RunID: run.ID,
			Type: schema.EventInputAccepted,
			Data: eventData(inputData{InputID: inputID, Mode: store.InputSteer}),
		})
	})
	if err != nil {
		return err
	}
	e.publishRunEvents(scope, in.RunID)
	return nil
}

// Enqueue appends a follow-up input to a task. When the task has no active
// run and dispatch is active, the oldest queued input is claimed
// immediately and a new run is created in the same transaction.
func (e *Engine) Enqueue(ctx context.Context, in EnqueueInput) (RunRef, error) {
	scope := ScopeOf(ctx)
	if len(in.Content) == 0 {
		return RunRef{}, schema.Errorf(schema.CodeInvalidInput, "enqueue: empty content")
	}
	var pdef agent.Definition
	if in.Definition != nil {
		pdef = *in.Definition
		if _, err := e.checkWorkdir(in.Definition.Workdir); err != nil {
			return RunRef{}, err
		}
	}
	if err := e.checkPromptSubmit(ctx, pdef, in.TaskID, in.Content); err != nil {
		return RunRef{}, err
	}
	inputID := in.InputID
	if inputID == "" {
		inputID = id.New("in")
	}
	var ref RunRef
	err := e.transact(ctx, func(tx store.Tx) error {
		if _, err := tx.Tasks().Ensure(ctx, scope, in.TaskID); err != nil {
			return err
		}
		seq, err := tx.Inputs().NextQueueSeq(ctx, scope, in.TaskID)
		if err != nil {
			return err
		}
		rec := &store.InputRecord{
			Scope: scope, ID: inputID, TaskID: in.TaskID,
			Mode: store.InputEnqueue, Status: store.InputQueued,
			QueueSeq:    seq,
			PayloadHash: hashJSON(in.Content),
			Content:     in.Content,
			CreatedAt:   e.now(),
		}
		if _, dup, err := tx.Inputs().Insert(ctx, rec); err != nil {
			return err
		} else if dup {
			return nil // idempotent retry: keep prior queue position
		}
		if err := e.appendEventTx(tx, &schema.Event{
			Scope: scope, TaskID: in.TaskID,
			Type: schema.EventInputAccepted,
			Data: eventData(inputData{InputID: inputID, Mode: store.InputEnqueue}),
		}); err != nil {
			return err
		}
		run, err := e.claimEnqueueTx(ctx, tx, scope, in.TaskID, in.Definition)
		if err != nil {
			return err
		}
		if run != nil {
			ref = RunRef{TaskID: in.TaskID, RunID: run.ID}
		}
		return nil
	})
	if err != nil {
		return RunRef{}, err
	}
	if ref.RunID != "" {
		e.publishRunEvents(scope, ref.RunID)
		e.notify()
	}
	return ref, nil
}

// claimEnqueueTx claims the task's oldest queued enqueue input and creates
// its run when the task has no active run and dispatch is active. Returns
// the created run or nil.
func (e *Engine) claimEnqueueTx(ctx context.Context, tx store.Tx, scope, taskID string, def *agent.Definition) (*store.RunRecord, error) {
	task, err := tx.Tasks().Get(ctx, scope, taskID)
	if err != nil {
		return nil, err
	}
	if task.DispatchPolicy != store.DispatchActive {
		return nil, nil
	}
	in, ok, err := tx.Inputs().OldestQueuedEnqueue(ctx, scope, taskID)
	if err != nil || !ok {
		return nil, err
	}
	// Use the input's definition when provided, else inherit the previous
	// run's.
	var d agent.Definition
	if def != nil {
		d = *def
	} else if prev, ok, err := tx.Runs().LatestByTask(ctx, scope, taskID); err != nil {
		return nil, err
	} else if ok {
		d = prev.Definition
	} else {
		return nil, schema.Errorf(schema.CodeInvalidInput,
			"enqueue: no definition available for new task run")
	}
	// The run insert may hit the active-run unique index; that expected
	// task_busy must not poison the surrounding transaction, so when the
	// backend supports savepoints the insert runs inside one (Postgres
	// aborts the whole tx on any statement error).
	var run store.RunRecord
	create := func(inner store.Tx) error {
		r, err := e.createRunTx(ctx, inner, scope, taskID, d, in.Content, "", "", nil)
		if err != nil {
			return err
		}
		run = r
		return nil
	}
	var cerr error
	if sp, ok := tx.(store.Savepointer); ok {
		cerr = sp.Savepoint(ctx, create)
	} else {
		cerr = create(tx)
	}
	err = cerr
	if err != nil {
		// task_busy → input stays queued
		if schema.CodeOf(err) == schema.CodeTaskBusy {
			return nil, nil
		}
		return nil, err
	}
	if _, err := tx.Inputs().UpdateStatus(ctx, scope, in.ID,
		[]string{store.InputQueued, store.InputClaimed}, store.InputApplied); err != nil {
		return nil, err
	}
	if err := e.appendEventTx(tx, &schema.Event{
		Scope: scope, TaskID: taskID, RunID: run.ID,
		Type: schema.EventInputApplied,
		Data: eventData(inputData{InputID: in.ID, Mode: store.InputEnqueue}),
	}); err != nil {
		return nil, err
	}
	return &run, nil
}

// ContinueTask re-activates a held task and claims its oldest queued
// input.
func (e *Engine) ContinueTask(ctx context.Context, taskID string) (RunRef, error) {
	scope := ScopeOf(ctx)
	var ref RunRef
	err := e.transact(ctx, func(tx store.Tx) error {
		if err := tx.Tasks().SetDispatchPolicy(ctx, scope, taskID, store.DispatchActive); err != nil {
			return err
		}
		run, err := e.claimEnqueueTx(ctx, tx, scope, taskID, nil)
		if err != nil {
			return err
		}
		if run != nil {
			ref = RunRef{TaskID: taskID, RunID: run.ID}
		}
		return nil
	})
	if err != nil {
		return RunRef{}, err
	}
	if ref.RunID != "" {
		e.publishRunEvents(scope, ref.RunID)
		e.notify()
	}
	return ref, nil
}

// Cancel requests cancellation. A queued or waiting run finalizes as
// cancelled immediately; a running run aborts its in-flight model/tool
// work and finalizes at the next boundary.
func (e *Engine) Cancel(ctx context.Context, runID string) error {
	scope := ScopeOf(ctx)
	var fx finalizeEffects
	// The run's version moves under a live worker (model-turn and
	// tool-result commits); a CAS loser retries the whole idempotent tx.
	var err error
	for i := 0; i < 5; i++ {
		fx = finalizeEffects{}
		err = e.transact(ctx, func(tx store.Tx) error {
			run, err := tx.Runs().Get(ctx, scope, runID)
			if err != nil {
				return err
			}
			if store.TerminalRun(run.Status) {
				return nil // already done
			}
			run.CancelRequested = true
			if run.Status == store.RunQueued || run.Status == store.RunWaiting {
				return e.finalizeTx(ctx, tx, &run, store.RunCancelled,
					"", nil, &fx)
			}
			// Running: abort in-flight work and re-queue the run so the
			// next boundary finalizes it cancelled even if the worker
			// already left.
			run.Status = store.RunQueued
			run.UpdatedAt = e.now()
			return tx.Runs().Update(ctx, &run, run.Version)
		})
		if schema.CodeOf(err) != schema.CodeStateConflict {
			break
		}
	}
	if err != nil {
		return err
	}
	e.applyFinalizeEffects(&fx)
	e.publishRunEvents(scope, runID)
	e.cancelWork(runID)
	e.notify()
	return nil
}

// Manifests returns the run's context manifests (one per model call,
// including compaction calls), in turn order.
func (e *Engine) Manifests(ctx context.Context, runID string) ([]store.ManifestRecord, error) {
	scope := ScopeOf(ctx)
	var out []store.ManifestRecord
	err := e.readTx(ctx, func(tx store.Tx) error {
		if _, err := tx.Runs().Get(ctx, scope, runID); err != nil {
			return err
		}
		var merr error
		out, merr = tx.Manifests().ListByRun(ctx, scope, runID)
		return merr
	})
	return out, err
}

// hashJSON is the dedup fingerprint for request payloads.
func hashJSON(v any) string {
	b, _ := json.Marshal(v)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:16])
}

// errResult builds an is_error tool result.
func errResult(text string) *tool.Result {
	return &tool.Result{
		Content: []schema.Block{{Type: schema.BlockText, Text: text}},
		IsError: true,
	}
}

func okResult(text string) *tool.Result {
	return &tool.Result{
		Content: []schema.Block{{Type: schema.BlockText, Text: text}},
	}
}

func contains(ids []string, id string) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

func removeID(ids []string, id string) []string {
	out := ids[:0]
	for _, x := range ids {
		if x != id {
			out = append(out, x)
		}
	}
	return out
}

// hasMemoryTool reports whether tools lists any memory_* tool.
func hasMemoryTool(tools []string) bool {
	for _, t := range tools {
		if strings.HasPrefix(t, "memory_") {
			return true
		}
	}
	return false
}

// AppendExchange records a user input and a fixed assistant reply as a
// finished run of the task without calling any model (used for content
// moderation). It continues the task exactly like a normal run — the
// previous run's context is carried over, so later runs keep the whole
// conversation — and fails with task_busy while a run is active. An empty
// taskID starts a new task. The run's definition carries the "moderated"
// extension and has zero usage.
func (e *Engine) AppendExchange(ctx context.Context, scope, taskID, agentName string, user, assistant []schema.Block) (RunRef, error) {
	if len(user) == 0 || len(assistant) == 0 {
		return RunRef{}, schema.Errorf(schema.CodeInvalidInput, "exchange needs user and assistant content")
	}
	if taskID == "" {
		taskID = id.New("task")
	}
	var ref RunRef
	var fx finalizeEffects
	err := e.transact(ctx, func(tx store.Tx) error {
		fx = finalizeEffects{}
		// Tasks are keyed by (scope, id): Ensure creates the task in this
		// scope when a caller-chosen id (e.g. a session) has no run yet.
		if _, err := tx.Tasks().Ensure(ctx, scope, taskID); err != nil {
			return err
		}
		def := agent.Definition{Name: agentName,
			Extensions: map[string]json.RawMessage{"moderated": json.RawMessage(`true`)}}
		run, err := e.createRunTx(ctx, tx, scope, taskID, def, user, "", "", nil)
		if err != nil {
			return err
		}
		seq, err := e.msgs(tx).NextSeq(ctx, scope, run.ID)
		if err != nil {
			return err
		}
		if err := e.msgs(tx).Append(ctx, &store.MessageRecord{RunID: run.ID, Seq: seq,
			Message: schema.Message{ID: id.New("msg"), Role: schema.RoleAssistant,
				Content: assistant, StopReason: schema.StopEndTurn, CreatedAt: e.now()}}); err != nil {
			return err
		}
		ref = RunRef{TaskID: taskID, RunID: run.ID}
		return e.finalizeTx(ctx, tx, &run, store.RunSucceeded, schema.Text(assistant), nil, &fx)
	})
	if err != nil {
		return RunRef{}, err
	}
	e.applyFinalizeEffects(&fx)
	e.publishRunEvents(scope, ref.RunID)
	return ref, nil
}

// noteEditedByReviewer marks a call whose arguments a reviewer changed:
// its result tells the model which arguments actually ran.
const noteEditedByReviewer = "edited_by_reviewer"

// noteRespondedByReviewer marks a call the reviewer answered in the tool's
// place (Decision.Respond): its result is the answer, the tool never ran.
const noteRespondedByReviewer = "responded_by_reviewer"
