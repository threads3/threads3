package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/instructions"
	"github.com/threads3/framework/internal/id"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/sandbox"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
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
	if f := req.Fork; f != nil && f.Interrupt {
		// fork from a run still working: stop it first
		var active bool
		_ = e.readTx(ctx, func(tx store.Tx) error {
			r, err := tx.Runs().Get(ctx, scope, f.RunID)
			active = err == nil && !store.TerminalRun(r.Status)
			return err
		})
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
	if r := req.Definition.OnRefusal; r != "" && r != "fail" {
		return RunRef{}, schema.Errorf(schema.CodeInvalidInput, "on_refusal must be empty or \"fail\", got %q", r)
	}
	if len(req.Principal) > maxPrincipal || len(PrincipalOf(ctx)) > maxPrincipal {
		return RunRef{}, schema.Errorf(schema.CodeInvalidInput, "principal exceeds %d bytes", maxPrincipal)
	}
	if req.Principal != "" {
		ctx = WithPrincipal(ctx, req.Principal)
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
			Type: schema.BlockText, Text: instructions.Wrap(f)})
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
	e.appendEventTx(tx, &schema.Event{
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
	})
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
		if existing, dup, err := tx.Inputs().Insert(ctx, rec); err != nil {
			return err
		} else if dup {
			_ = existing
			return nil // idempotent retry
		}
		e.appendEventTx(tx, &schema.Event{
			Scope: scope, TaskID: run.TaskID, RunID: run.ID,
			Type: schema.EventInputAccepted,
			Data: eventData(inputData{InputID: inputID, Mode: store.InputSteer}),
		})
		return nil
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
	if in.Definition != nil {
		if _, err := e.checkWorkdir(in.Definition.Workdir); err != nil {
			return RunRef{}, err
		}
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
		e.appendEventTx(tx, &schema.Event{
			Scope: scope, TaskID: in.TaskID,
			Type: schema.EventInputAccepted,
			Data: eventData(inputData{InputID: inputID, Mode: store.InputEnqueue}),
		})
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
	e.appendEventTx(tx, &schema.Event{
		Scope: scope, TaskID: taskID, RunID: run.ID,
		Type: schema.EventInputApplied,
		Data: eventData(inputData{InputID: in.ID, Mode: store.InputEnqueue}),
	})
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

// Decide resolves a pending approval via version CAS; a second concurrent
// decider gets state_conflict (T09). When no approval remains pending the
// run returns to queued.
func (e *Engine) Decide(ctx context.Context, d Decision) error {
	return e.DecideBatch(ctx, []Decision{d})
}

// DecideBatch applies several approval verdicts atomically (one
// transaction: all land or none) — "approve the whole turn". Each
// decision is checked exactly like Decide (pending, not expired, args
// hash, edited arguments re-validated).
func (e *Engine) DecideBatch(ctx context.Context, ds []Decision) error {
	scope := ScopeOf(ctx)
	if len(ds) == 0 || len(ds) > 100 {
		return schema.Errorf(schema.CodeInvalidInput, "1-100 decisions per batch")
	}
	seen := map[string]bool{}
	for i := range ds {
		d := &ds[i]
		if seen[d.CallID] {
			return schema.Errorf(schema.CodeInvalidInput, "duplicate decision for %s", d.CallID)
		}
		seen[d.CallID] = true
		if len(d.Input) > 0 && !d.Approve {
			return schema.Errorf(schema.CodeInvalidInput, "edited arguments only apply to an approval")
		}
		if utf8.RuneCountInString(d.Message) > 2000 {
			return schema.Errorf(schema.CodeInvalidInput, "rejection message too long (max 2000 characters)")
		}
		if len(d.Input) > 0 {
			var err error
			if d.Input, err = e.checkEditedInput(ctx, scope, d.CallID, d.Input); err != nil {
				return err
			}
		}
	}
	runs := map[string]bool{}
	// transactRetry is safe: every attempt re-reads the approvals, so an
	// already decided/expired approval still returns its explicit
	// conflict, while a CAS loss on the sibling call/run rows inside
	// settleApprovalTx retries cleanly. runs is reset per attempt.
	err := e.transactRetry(ctx, func() { runs = map[string]bool{} }, func(tx store.Tx) error {
		for _, d := range ds {
			ap, err := tx.Approvals().Get(ctx, scope, d.CallID)
			if err != nil {
				return err
			}
			switch ap.Decision {
			case store.ApprovalPending:
			case store.ApprovalExpired:
				return schema.Errorf(schema.CodeStateConflict, "approval %s expired", d.CallID)
			default:
				return schema.Errorf(schema.CodeStateConflict, "approval %s already decided", d.CallID)
			}
			if ap.ExpiresAt != nil && !e.now().Before(*ap.ExpiresAt) {
				return schema.Errorf(schema.CodeStateConflict, "approval %s expired", d.CallID)
			}
			if d.ExpectedArgsHash != "" && d.ExpectedArgsHash != ap.ArgsHash {
				return schema.Errorf(schema.CodeStateConflict, "approval %s args hash mismatch", d.CallID)
			}
			wantVersion := ap.Version
			if d.ExpectedVersion > 0 {
				wantVersion = d.ExpectedVersion
			}
			decision := store.ApprovalDenied
			if d.Approve {
				decision = store.ApprovalApproved
			}
			if _, err := tx.Approvals().Decide(ctx, scope, d.CallID, decision, d.Actor, wantVersion, e.now()); err != nil {
				return err
			}
			runID, err := e.settleApprovalTx(ctx, tx, ap, decision, d.Actor, denyText(d.Message), d.Input)
			if err != nil {
				return err
			}
			if runID != "" {
				runs[runID] = true
				parent, err := e.wakeGraphParentTx(ctx, tx, scope, runID)
				if err != nil {
					return err
				}
				if parent != "" {
					runs[parent] = true
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for runID := range runs {
		e.publishRunEvents(scope, runID)
	}
	if len(runs) > 0 {
		e.notify()
	}
	return nil
}

// denyText is the tool result of a user rejection, with the reviewer's
// reason when given.
func denyText(msg string) string {
	if msg = strings.TrimSpace(msg); msg != "" {
		return "tool call denied by the user: " + msg + "\nDo not retry the same call; follow the user's note or ask how to proceed."
	}
	return "tool call denied by the user. Do not retry it or try to achieve the same effect another way; ask the user how to proceed."
}

// settleApprovalTx applies a resolved approval to its call, emits
// approval.resolved, and re-queues the run when no approval remains
// pending. denyText is the tool_result shown to the model on denial.
func (e *Engine) settleApprovalTx(ctx context.Context, tx store.Tx, ap store.ApprovalRecord, decision, actor, denyText string, edited json.RawMessage) (string, error) {
	call, err := tx.Calls().Get(ctx, ap.Scope, ap.CallID)
	if err != nil {
		return "", err
	}
	ad := approvalData{CallID: ap.CallID, Name: call.Name, Decision: decision, Actor: actor}
	if decision == store.ApprovalApproved {
		call.Status = store.CallPrepared
		if len(edited) > 0 && hashJSON(edited) != call.ArgsHash {
			ad.Edited, ad.Input, ad.OriginalArgsHash = true, edited, call.ArgsHash
			call.Input, call.ArgsHash, call.Note = edited, hashJSON(edited), noteEditedByReviewer
		}
	} else {
		call.Status = store.CallDenied
		call.Result = errResult(denyText)
	}
	call.UpdatedAt = e.now()
	if err := tx.Calls().Update(ctx, &call); err != nil {
		return "", err
	}
	if call.Turn == nestedTurn {
		if err := e.resumeSuspendedTx(ctx, tx, call); err != nil {
			return "", err
		}
	}
	run, err := tx.Runs().Get(ctx, ap.Scope, ap.RunID)
	if err != nil {
		return "", err
	}
	if e.cfg.testHooks != nil && e.cfg.testHooks.beforeSettleEvent != nil {
		e.cfg.testHooks.beforeSettleEvent()
	}
	e.appendEventTx(tx, &schema.Event{
		Scope: ap.Scope, TaskID: run.TaskID, RunID: run.ID,
		Type: schema.EventApprovalResolved,
		Data: eventData(ad),
	})
	pending, err := tx.Approvals().PendingForRun(ctx, ap.Scope, run.ID)
	if err != nil {
		return "", err
	}
	if len(pending) == 0 && run.Status == store.RunWaiting && run.WaitReason == store.WaitApproval {
		e.setStatusTx(tx, &run, store.RunQueued, "", "approvals resolved")
		run.UpdatedAt = e.now()
		if err := tx.Runs().Update(ctx, &run, run.Version); err != nil {
			return "", err
		}
	}
	return run.ID, nil
}

// normalizeResolution canonicalizes a Resolution's action (legacy
// aliases) and validates its requirements.
func normalizeResolution(res *Resolution) error {
	if a, ok := resolveAliases[res.Action]; ok {
		res.Action = a
	}
	switch res.Action {
	case ResolveRequery:
	case ResolveConfirmApplied, ResolveConfirmNotApplied:
		if strings.TrimSpace(res.Note) == "" {
			return schema.Errorf(schema.CodeInvalidInput,
				"%s requires a note declaring what happened", res.Action)
		}
	case ResolveAuthorizeRetry:
		if !res.RiskAcknowledged {
			return schema.Errorf(schema.CodeInvalidInput,
				"authorize_retry requires risk_acknowledged")
		}
	case ResolveAbandon:
	default:
		return schema.Errorf(schema.CodeInvalidInput,
			"unknown resolution action %q", res.Action)
	}
	return nil
}

// ResolveOperation resolves a call left in an unknown state by a crash.
// Actions (runtime.Resolve*): requery consults a RecoverableTool,
// confirm_applied / confirm_not_applied save a user declaration,
// authorize_retry re-executes under acknowledged duplicate-effect risk,
// abandon feeds an unknown-effect error to the model. Every resolution
// writes a reconciliations audit row (deduplicated by RequestID — a
// repeat returns the stored row unchanged) and emits tool.reconciled.
// It returns the audit record that applies to this request.
func (e *Engine) ResolveOperation(ctx context.Context, res Resolution) (store.ReconciliationRecord, error) {
	scope := ScopeOf(ctx)

	// Resolve the call inside the caller's scope first so cross-scope
	// requests get not_found rather than a validation error.
	var call store.CallRecord
	var requeryResult *tool.Result
	requeryKnown := false
	err := e.readTx(ctx, func(tx store.Tx) error {
		var err error
		call, err = tx.Calls().Get(ctx, scope, res.CallID)
		return err
	})
	if err != nil {
		return store.ReconciliationRecord{}, err
	}
	if err := normalizeResolution(&res); err != nil {
		return store.ReconciliationRecord{}, err
	}
	if res.RequestID == "" {
		res.RequestID = "auto:" + id.New("recon")
	}
	if res.Action == ResolveRequery {
		t, _ := e.tools.Get(call.Name)
		rt, ok := t.(tool.RecoverableTool)
		if !ok {
			return store.ReconciliationRecord{}, schema.Errorf(
				schema.CodeCapabilityMissing,
				"tool %s cannot requery its outcome", call.Name)
		}
		var wd string
		var runDef agent.Definition
		if rerr := e.readTx(ctx, func(tx store.Tx) error {
			run, err := tx.Runs().Get(ctx, scope, call.RunID)
			runDef = run.Definition
			return err
		}); rerr != nil {
			return store.ReconciliationRecord{}, rerr
		}
		if w, werr := e.runWorkdir(runDef); werr != nil {
			return store.ReconciliationRecord{}, schema.Errorf(schema.CodeStateConflict, "workdir unavailable: %v", werr)
		} else {
			wd = w
		}
		r, known, err := rt.Reconcile(ctx, tool.Call{
			Scope: scope, RunID: call.RunID, CallID: call.CallID,
			Input: call.Input, Workdir: wd,
		})
		if err != nil {
			return store.ReconciliationRecord{}, err
		}
		if known {
			requeryKnown = true
			requeryResult = &r
		}
	}

	var stored store.ReconciliationRecord
	var runID string
	// transactRetry is safe: every attempt re-reads the call/run rows,
	// Reconciliations().Dedupe is idempotent on a duplicate RequestID
	// (returns the stored verdict), and the requery result captured
	// above is read-only input. Outputs are reset per attempt.
	err = e.transactRetry(ctx, func() {
		stored, runID = store.ReconciliationRecord{}, ""
	}, func(tx store.Tx) error {
		call, err := tx.Calls().Get(ctx, scope, res.CallID)
		if err != nil {
			return err
		}
		run, err := tx.Runs().Get(ctx, scope, call.RunID)
		if err != nil {
			return err
		}
		runID = run.ID

		rec := &store.ReconciliationRecord{
			Scope: scope, CallID: res.CallID, Action: res.Action,
			Actor: res.Actor, Note: res.Note, RequestID: res.RequestID,
			CreatedAt: e.now(),
		}
		switch res.Action {
		case ResolveRequery:
			rec.Source = store.SourceProviderObserved
		default:
			rec.Source = store.SourceUserAsserted
		}
		var inserted bool
		stored, inserted, err = tx.Reconciliations().Dedupe(ctx, rec)
		if err != nil {
			return err
		}
		if !inserted {
			return nil // duplicate request id — original already applied
		}
		if call.Status != store.CallUnknown {
			return schema.Errorf(schema.CodeStateConflict,
				"call %s status %s is not unknown", res.CallID, call.Status)
		}
		e.appendEventTx(tx, &schema.Event{
			Scope: scope, TaskID: run.TaskID, RunID: run.ID,
			Type: schema.EventToolReconciled,
			Data: eventData(map[string]any{
				"call_id": call.CallID, "name": call.Name,
				"action": stored.Action, "source": stored.Source,
				"actor": stored.Actor, "seq": stored.Seq,
			}),
		})

		switch res.Action {
		case ResolveRequery:
			if requeryKnown {
				call.Result = requeryResult
				call.Note = store.SourceProviderObserved
				if requeryResult.IsError {
					call.Status = store.CallFailed
				} else {
					call.Status = store.CallSucceeded
				}
			}
			// still unknown: keep status; the audit row records the query
		case ResolveConfirmApplied:
			call.Status = store.CallSucceeded
			call.Result = okResult("[user_asserted] " + res.Note)
			call.Note = store.SourceUserAsserted
		case ResolveConfirmNotApplied, ResolveAuthorizeRetry:
			call.Status = store.CallPrepared
			call.Note = store.SourceUserAsserted
		case ResolveAbandon:
			call.Status = store.CallFailed
			call.Result = errResult("operation abandoned by user; effect unknown")
			call.Note = store.SourceUserAsserted
		}
		call.UpdatedAt = e.now()
		if err := tx.Calls().Update(ctx, &call); err != nil {
			return err
		}
		// When no unknown call remains, resume the run.
		calls, err := tx.Calls().ListByRun(ctx, scope, run.ID)
		if err != nil {
			return err
		}
		unknown := false
		for _, c := range calls {
			if c.Status == store.CallUnknown {
				unknown = true
			}
		}
		if !unknown && run.Status == store.RunWaiting && run.WaitReason == store.WaitReconcile {
			e.setStatusTx(tx, &run, store.RunQueued, "", "reconciled")
			run.UpdatedAt = e.now()
			return tx.Runs().Update(ctx, &run, run.Version)
		}
		return nil
	})
	if err != nil {
		return store.ReconciliationRecord{}, err
	}
	if runID != "" {
		e.publishRunEvents(scope, runID)
		e.notify()
	}
	return stored, nil
}

// Reconciliations returns a call's resolution audit history.
func (e *Engine) Reconciliations(ctx context.Context, callID string) ([]store.ReconciliationRecord, error) {
	scope := ScopeOf(ctx)
	var recs []store.ReconciliationRecord
	err := e.readTx(ctx, func(tx store.Tx) error {
		if _, err := tx.Calls().Get(ctx, scope, callID); err != nil {
			return err
		}
		var err error
		recs, err = tx.Reconciliations().List(ctx, scope, callID)
		return err
	})
	return recs, err
}

// finalizeEffects collects the post-commit follow-ups a finalize
// transaction produced: in-flight child runs to cancel and process
// leases the OS side must still reap (the record is already marked
// killed/lost inside the tx).
type finalizeEffects struct {
	cancelRuns []string
	procs      []store.ResourceRecord
	// finished feeds the after_agent hooks once the commit landed.
	finished map[string]AgentResult
	// wake: a parent may have been re-queued (wakeParentTx)
	wake bool
}

// applyFinalizeEffects performs the post-commit half of finalizeTx:
// kill the OS processes behind the marked leases and cancel in-flight
// child workers. Idempotent and best-effort.
func (e *Engine) applyFinalizeEffects(fx *finalizeEffects) {
	if fx == nil {
		return
	}
	if fx.wake {
		defer e.notify()
	}
	for _, rec := range fx.procs {
		if e.procs != nil {
			e.procs.reap(rec)
		}
	}
	for _, rid := range fx.cancelRuns {
		e.cancelWork(rid)
	}
	if len(fx.cancelRuns) > 0 {
		e.notify()
	}
	for _, r := range fx.finished {
		e.afterAgent(r)
	}
	fx.finished = nil
}

// finalizeTx commits a terminal status: the run moves through draining to
// its outcome; on success the task's oldest queued enqueue is claimed into
// the next run, on failure/cancel the task is held.
//
// It also propagates cancellation to non-terminal child runs (queued or
// waiting children finalize inline as cancelled; running children are
// re-queued with CancelRequested so their worker finalizes them) and
// marks the run's running process leases killed — the OS-level reap and
// child cancelWork happen post-commit via fx.
func (e *Engine) finalizeTx(ctx context.Context, tx store.Tx, run *store.RunRecord, outcome, result string, errInfo *store.ErrorInfo, fx *finalizeEffects) error {
	e.setStatusTx(tx, run, store.RunDraining, "", "")
	run.CancelRequested = false
	run.Status = outcome
	run.Result = result
	run.Error = errInfo
	fin := e.now()
	run.FinishedAt = &fin
	run.UpdatedAt = fin
	e.appendEventTx(tx, &schema.Event{
		Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID,
		Type: schema.EventRunStateChanged,
		Data: eventData(stateChangedData{From: store.RunDraining, To: outcome}),
	})

	// Commit the terminal status first: the partial unique index on active
	// runs must see this run as finished before claiming the next input.
	if err := tx.Runs().Update(ctx, run, run.Version); err != nil {
		return err
	}
	// the run's agentkit thread (and a reply the previous turn loop kept
	// for a resumed commit) die with the run
	if run.Definition.Graph == "" {
		for _, th := range [][2]string{{agentSaverScope, run.Scope + "/" + run.ID}, {"kernel-loop", run.Scope + "/" + run.ID}} {
			if err := tx.Kernel().DeleteThread(ctx, th[0], th[1]); err != nil {
				return err
			}
		}
	}

	// A graph run that ends leaves no step running or waiting: whatever was
	// in flight (or parked on an interrupt) is closed as cancelled.
	if run.Definition.Graph != "" {
		if err := e.closeGraphStepsTx(ctx, tx, *run, outcome); err != nil {
			return err
		}
	}

	if outcome == store.RunSucceeded {
		if _, err := e.claimEnqueueTx(ctx, tx, run.Scope, run.TaskID, nil); err != nil {
			return err
		}
	} else {
		if err := tx.Tasks().SetDispatchPolicy(ctx, run.Scope, run.TaskID,
			store.DispatchHeld); err != nil && schema.CodeOf(err) != schema.CodeNotFound {
			return err
		}
	}

	var cleanup cleanupData
	// Release the run's process leases: running ones are marked killed;
	// the OS-side reap is deferred to fx because it must not block the
	// transaction.
	if procs, err := tx.Resources().ListByRun(ctx, run.Scope, run.ID,
		[]string{store.ResourceRunning}); err != nil {
		return err
	} else {
		for i := range procs {
			procs[i].Status = store.ResourceKilled
			procs[i].UpdatedAt = fin
			if err := tx.Resources().Update(ctx, &procs[i]); err != nil {
				return err
			}
			if fx != nil {
				fx.procs = append(fx.procs, procs[i])
			}
			cleanup.Killed++
		}
	}

	// Propagate cancellation to the run's children: a parent entering a
	// terminal state takes its still-active children down with it.
	if children, err := tx.Runs().ListChildren(ctx, run.Scope, run.ID); err != nil {
		return err
	} else {
		for i := range children {
			ch := children[i]
			if store.TerminalRun(ch.Status) {
				continue
			}
			ch.CancelRequested = true
			switch ch.Status {
			case store.RunQueued, store.RunWaiting:
				// No worker is holding it: finalize inline (recursive —
				// its own children and leases fold into the same tx).
				if err := e.finalizeTx(ctx, tx, &ch,
					store.RunCancelled, "", nil, fx); err != nil {
					return err
				}
			default:
				// Running: the worker finalizes at the next boundary
				// after its ctx is cancelled post-commit; re-queue so a
				// re-claim also finalizes it if the worker left.
				ch.Status = store.RunQueued
				ch.UpdatedAt = fin
				if err := tx.Runs().Update(ctx, &ch, ch.Version); err != nil {
					return err
				}
				if fx != nil {
					fx.cancelRuns = append(fx.cancelRuns, ch.ID)
				}
			}
		}
	}

	// a parent waiting for its background sub-agents resumes after the last
	if err := e.wakeParentTx(ctx, tx, run); err != nil {
		return err
	}
	if fx != nil {
		fx.wake = true
	}

	if fx != nil && hasHook(e.middlewareFor(run.Definition), "after_agent") {
		if fx.finished == nil {
			fx.finished = map[string]AgentResult{}
		}
		// keyed by run: a retried transaction overwrites, never duplicates
		fx.finished[run.ID] = AgentResult{Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID,
			Definition: run.Definition, Status: outcome, Result: result}
	}
	e.appendEventTx(tx, &schema.Event{
		Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID,
		Type: schema.EventRunFinished,
		Data: eventData(runFinishedData{Status: outcome, Result: result,
			Output: run.Output,
			Error:  errInfo, Usage: run.Usage, Cleanup: cleanup}),
	})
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

// closeGraphStepsTx marks every step of a finished graph run that is still
// running or waiting (top level and nested) as cancelled and emits the same
// per-step event a completed step does, so watchers update.
func (e *Engine) closeGraphStepsTx(ctx context.Context, tx store.Tx, run store.RunRecord, outcome string) error {
	steps, err := tx.Graph().ListSteps(ctx, run.Scope, run.ID)
	if err != nil {
		return err
	}
	reason := "run ended"
	if outcome == store.RunCancelled {
		reason = "run cancelled"
	}
	fin := e.now()
	for i := range steps {
		st := steps[i]
		if st.Status != store.GraphStepRunning && st.Status != store.GraphStepWaiting {
			continue
		}
		st.Status = store.GraphStepCancelled
		st.Error = reason
		st.FinishedAt = &fin
		if err := tx.Graph().UpdateStep(ctx, &st); err != nil {
			return err
		}
		e.graphEventTx(tx, run, schema.EventGraphNodeCompleted, graphNodeData{
			Node: st.Node, StepKey: st.StepKey, Branch: st.Branch,
			Status: store.GraphStepCancelled, Error: reason})
	}
	return nil
}

// forkPrefix returns the source run's messages a fork copies: the active
// context (ContextStartSeq ≤ seq) before BeforeSeq. The message at
// BeforeSeq must be a user message with text or an image (the one the fork's
// input replaces).
func (e *Engine) forkPrefix(ctx context.Context, tx store.Tx, scope string, f ForkFrom) ([]store.MessageRecord, error) {
	src, err := tx.Runs().Get(ctx, scope, f.RunID)
	if err != nil {
		return nil, err // not_found for other scopes
	}
	if !store.TerminalRun(src.Status) {
		return nil, schema.Errorf(schema.CodeStateConflict, "fork: run %s is still active", f.RunID)
	}
	if src.ContextStartSeq > 1 && f.BeforeSeq <= src.ContextStartSeq {
		return nil, schema.Errorf(schema.CodeInvalidInput, "上下文已被压缩，无法从这里分叉")
	}
	msgs, err := e.msgs(tx).List(ctx, scope, f.RunID)
	if err != nil {
		return nil, err
	}
	var at *store.MessageRecord
	var out []store.MessageRecord
	for i := range msgs {
		m := msgs[i]
		switch {
		case m.Seq == f.BeforeSeq:
			at = &msgs[i]
		case m.Seq < f.BeforeSeq && m.Seq >= src.ContextStartSeq:
			out = append(out, m)
		}
	}
	if at == nil {
		return nil, schema.Errorf(schema.CodeInvalidInput, "fork: no message at seq %d", f.BeforeSeq)
	}
	hasContent := false
	if at.Message.Role == schema.RoleUser {
		for _, b := range at.Message.Content {
			if (b.Type == schema.BlockText && strings.TrimSpace(b.Text) != "") || b.Type == schema.BlockImage {
				hasContent = true
			}
		}
	}
	if !hasContent {
		return nil, schema.Errorf(schema.CodeInvalidInput, "fork: the message at seq %d is not a user message with text or an image", f.BeforeSeq)
	}
	if err := applyForkEdits(out, f.Edits); err != nil {
		return nil, err
	}
	return out, nil
}

// forkGraphSeed initializes the new run's checkpoint from a source graph
// run's step snapshot (LangGraph update_state): the snapshot plus
// StatePatch (each key folded through its reducer) becomes the state,
// the step's outgoing edges pick the next node, and the source's visit
// counts carry over so loop bounds keep working. The source run is never
// modified; a history.edited event lists the patched keys.
func (e *Engine) forkGraphSeed(ctx context.Context, tx store.Tx, scope string, run store.RunRecord, f ForkFrom) error {
	src, err := tx.Runs().Get(ctx, scope, f.RunID)
	if err != nil {
		return err // not_found for other scopes
	}
	if !store.TerminalRun(src.Status) {
		return schema.Errorf(schema.CodeStateConflict, "fork: run %s is still active", f.RunID)
	}
	if src.Definition.Graph == "" || run.Definition.Graph == "" {
		return schema.Errorf(schema.CodeInvalidInput, "fork: graph_step needs graph runs on both sides")
	}
	g, err := e.graphByName(run.Definition.Graph)
	if err != nil {
		return err
	}
	if gs, err := e.graphByName(src.Definition.Graph); err != nil || gs.Digest() != g.Digest() {
		return schema.Errorf(schema.CodeInvalidInput, "fork: the fork must use the source run's graph")
	}
	step, err := tx.Graph().GetStep(ctx, scope, src.ID, f.GraphStep)
	if err != nil {
		return schema.Errorf(schema.CodeInvalidInput, "fork: no graph step %q in run %s", f.GraphStep, f.RunID)
	}
	if step.Branch != "" || step.Status != store.GraphStepSucceeded {
		return schema.Errorf(schema.CodeInvalidInput, "fork: step %q is not a finished root step", f.GraphStep)
	}
	if len(step.State) == 0 {
		return schema.Errorf(schema.CodeInvalidInput, "fork: step %q has no state snapshot", f.GraphStep)
	}
	node, ok := g.Nodes[step.Node]
	if !ok {
		return schema.Errorf(schema.CodeInvalidInput, "fork: step %q references unknown node %q", f.GraphStep, step.Node)
	}
	state := map[string]json.RawMessage{}
	if err := json.Unmarshal(step.State, &state); err != nil {
		return schema.Errorf(schema.CodeInternal, "fork: corrupted state snapshot at %q", f.GraphStep)
	}
	keys := make([]string, 0, len(f.StatePatch))
	for k, v := range f.StatePatch {
		if err := graph.Apply(state, g.State[k], k, v); err != nil {
			return schema.Errorf(schema.CodeInvalidInput, "fork: state patch on %q: %s", k, err)
		}
		keys = append(keys, k)
	}
	slices.Sort(keys)
	next := ""
	for _, e2 := range node.Next {
		if e2.When == nil || e2.When.Eval(state) {
			next = e2.To
			break
		}
	}
	if next == graph.END {
		next = ""
	}
	visits := map[string]int{}
	if srcCP, err := tx.Graph().GetCheckpoint(ctx, scope, src.ID); err == nil {
		for k, v := range srcCP.Visits {
			visits[k] = v
		}
	}
	cp := store.GraphCheckpointRecord{
		Scope: scope, RunID: run.ID,
		State: state, Visits: visits, UpdatedAt: e.now(),
	}
	if next != "" {
		cp.Frontier = []string{next}
	}
	if err := tx.Graph().PutCheckpoint(ctx, &cp, 0); err != nil {
		return err
	}
	e.appendEventTx(tx, &schema.Event{
		Scope: scope, TaskID: run.TaskID, RunID: run.ID,
		Type: schema.EventHistoryEdited,
		Data: eventData(struct {
			SourceRunID string   `json:"source_run_id"`
			StepKey     string   `json:"step_key"`
			Keys        []string `json:"keys"`
		}{src.ID, f.GraphStep, keys}),
	})
	return nil
}

// applyForkEdits rewrites copied messages in place (they are fresh copies;
// the source run's records are untouched).
func applyForkEdits(msgs []store.MessageRecord, edits []ForkEdit) error {
	if len(edits) > 50 {
		return schema.Errorf(schema.CodeInvalidInput, "fork: at most 50 edits")
	}
	for _, ed := range edits {
		if len(ed.Text) > 256<<10 {
			return schema.Errorf(schema.CodeInvalidInput, "fork: edit text too long")
		}
		i := slices.IndexFunc(msgs, func(m store.MessageRecord) bool { return m.Seq == ed.Seq })
		if i < 0 {
			return schema.Errorf(schema.CodeInvalidInput, "fork: no copied message at seq %d", ed.Seq)
		}
		content := slices.Clone(msgs[i].Message.Content)
		done := false
		for j, b := range content {
			switch {
			case ed.CallID != "" && b.Type == schema.BlockToolResult && b.ToolCallID == ed.CallID:
				b.Content = []schema.Block{{Type: schema.BlockText, Text: ed.Text}}
				b.IsError = false
				content[j], done = b, true
			case ed.CallID == "" && b.Type == schema.BlockText && !done:
				b.Text = ed.Text
				content[j], done = b, true
			}
			if done {
				break
			}
		}
		if !done {
			if ed.CallID != "" {
				return schema.Errorf(schema.CodeInvalidInput, "fork: no tool result %s at seq %d", ed.CallID, ed.Seq)
			}
			if msgs[i].Message.Role == schema.RoleUser && slices.ContainsFunc(content, func(b schema.Block) bool { return b.Type == schema.BlockToolResult }) {
				return schema.Errorf(schema.CodeInvalidInput, "fork: seq %d holds tool results — edit one by call_id", ed.Seq)
			}
			content = append(content, schema.Block{Type: schema.BlockText, Text: ed.Text})
		}
		msgs[i].Message.Content = content
	}
	return nil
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
		return e.finalizeTx(ctx, tx, &run, store.RunSucceeded, blockText(assistant), nil, &fx)
	})
	if err != nil {
		return RunRef{}, err
	}
	e.applyFinalizeEffects(&fx)
	e.publishRunEvents(scope, ref.RunID)
	return ref, nil
}

func blockText(blocks []schema.Block) string {
	var b strings.Builder
	for _, bl := range blocks {
		if bl.Type == schema.BlockText {
			b.WriteString(bl.Text)
		}
	}
	return b.String()
}

// checkEditedInput validates reviewer-edited arguments for a pending
// approval: canonical JSON, the tool's schema, the definition's policy
// deny rules and the pre-hooks (a hook deny cannot be approved around).
func (e *Engine) checkEditedInput(ctx context.Context, scope, callID string, input json.RawMessage) (json.RawMessage, error) {
	if len(input) > 256<<10 || !json.Valid(input) {
		return nil, schema.Errorf(schema.CodeInvalidInput, "edited arguments must be valid JSON (≤256 KiB)")
	}
	var v any
	_ = json.Unmarshal(input, &v)
	canon, _ := json.Marshal(v)
	var call store.CallRecord
	var run store.RunRecord
	if err := e.readTx(ctx, func(tx store.Tx) error {
		var err error
		if call, err = tx.Calls().Get(ctx, scope, callID); err != nil {
			return err
		}
		run, err = tx.Runs().Get(ctx, scope, call.RunID)
		return err
	}); err != nil {
		return nil, err
	}
	t, ok := e.toolFor(run.Definition, call.Name)
	if !ok {
		return nil, schema.Errorf(schema.CodeInvalidInput, "tool %q is not registered", call.Name)
	}
	spec := t.Spec()
	if err := tool.Validate(spec, canon); err != nil {
		return nil, schema.Errorf(schema.CodeInvalidInput, "edited arguments do not match the tool schema: %v", err)
	}
	sandboxed := run.Definition.Sandbox != "" && run.Definition.Sandbox != sandbox.ModeNone
	if policy.Evaluate(run.Definition.Policy, spec, canon, policy.Env{Sandboxed: sandboxed}) == policy.DecisionDeny {
		return nil, schema.Errorf(schema.CodePolicyDenied, "the edited arguments are denied by the agent's policy")
	}
	if hr := e.hooksFor(run.Definition); hr != nil {
		if out := hr.Pre(withCallID(ctx, call.CallID), call.Name, canon, run.ID, run.TaskID, e.cfg.Workdir); out.Decision == hooks.DecDeny {
			return nil, schema.Errorf(schema.CodePolicyDenied, "the edited arguments are blocked by a hook: %s", truncStr(out.Reason, 512))
		}
	}
	return canon, nil
}

// noteEditedByReviewer marks a call whose arguments a reviewer changed:
// its result tells the model which arguments actually ran.
const noteEditedByReviewer = "edited_by_reviewer"
