package runtime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/graph"
	"github.com/threads3/threads3/kernel/checkpoint"
	"github.com/threads3/threads3/kernel/checkpoint/storesaver"
	"github.com/threads3/threads3/memory"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/sandbox"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/skills"
	"github.com/threads3/threads3/store"
	"github.com/threads3/threads3/tool"
)

// Engine runs agent definitions against a store.
type Engine struct {
	wfState // graph runs as kernel workflows
	// deep assembles definitions with deep capabilities (Config.Deep)
	deep *deep.Harnesses
	// skillCat is the current skill catalog (Config.Skills, swapped by SetSkills)
	skillCat atomic.Pointer[skills.Catalog]
	mwMu     sync.RWMutex // guards cfg.Middleware (SetMiddleware)
	hookMu   sync.RWMutex
	sinkPend sync.Map  // store.Tx → *[]schema.Event awaiting commit (EventSink)
	memCache NodeCache // default NodeCache

	cfg     Config
	store   store.Store
	modelMu sync.RWMutex
	models  map[string]model.Model // guarded by modelMu (SetModel/RemoveModel change it at run time)
	tools   *tool.Registry
	log     *slog.Logger
	sem     chan struct{}
	epoch   int64

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	wake   chan struct{}

	subsMu sync.Mutex
	subs   map[string][]*subscription // runID -> watchers
	pubSeq map[string]int64           // runID -> highest persisted seq fanned out
	// pubPend: runID -> a notify-triggered publish queued or running
	// (LISTEN/NOTIFY fires per run change; bursts merge into one read)
	pubMu   sync.Mutex
	pubPend map[string]*pubPending
	// subScope: runID -> scope of its watchers (multi-instance: watched runs
	// executing on other engines are polled for new events)
	subScope map[string]string

	workMu  sync.Mutex
	workCtx map[string]*workReg // runID -> cancel of in-flight work
	// workScope: runID -> scope of runs executing here (multi-instance checks)
	workScope map[string]string

	procs *procManager // background process leases; nil without StateDir

	linted sync.Map // LintChain warnings already logged

	// values one stage of a run's step hands to a later stage in this
	// process, keyed by run id (engine-generated, unique across scopes)
	turnMetas  runHandoff[turnMeta]        // model call → message.completed (projectStep)
	stepEvents runHandoff[*[]schema.Event] // projectStep → EventSink (afterStep)
}

// runHandoff passes per-run values between stages of one step; a run's
// entries are dropped when its work on this engine ends.
type runHandoff[V any] struct {
	mu sync.Mutex
	m  map[string]V
}

func (h *runHandoff[V]) put(runID string, v V) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.m == nil {
		h.m = map[string]V{}
	}
	h.m[runID] = v
}

func (h *runHandoff[V]) take(runID string) (V, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	v, ok := h.m[runID]
	delete(h.m, runID)
	return v, ok
}

// New opens the engine: it performs crash recovery (epoch bump, re-queue of
// non-terminal runs, dispatching-call reconciliation) and starts the
// scheduler.
func New(ctx context.Context, cfg Config) (*Engine, error) {
	if cfg.Store == nil {
		return nil, schema.Errorf(schema.CodeInvalidInput, "store required")
	}
	if cfg.Tools == nil {
		cfg.Tools = tool.NewRegistry()
	}
	if cfg.MaxActiveRuns <= 0 {
		cfg.MaxActiveRuns = 8
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	if cfg.InlineLimit <= 0 {
		cfg.InlineLimit = defaultInlineLimit
	}
	if cfg.Sandbox == nil {
		cfg.Sandbox = sandbox.Default()
	}
	if k := cfg.CheckpointKey; k != nil {
		if _, err := checkpoint.Encrypted(checkpoint.NewMemory(), k); err != nil {
			return nil, schema.Errorf(schema.CodeInvalidInput, "%v", err)
		}
	}
	if cfg.MaxSubagentDepth <= 0 {
		cfg.MaxSubagentDepth = 1
	}
	e := &Engine{
		cfg:      cfg,
		store:    cfg.Store,
		models:   copyModels(cfg.Models),
		tools:    cfg.Tools,
		log:      cfg.Logger,
		sem:      make(chan struct{}, cfg.MaxActiveRuns),
		memCache: NewMemNodeCache(1000),
		wake:     make(chan struct{}, 1),
		subs:     map[string][]*subscription{},
		pubSeq:   map[string]int64{},
		pubPend:  map[string]*pubPending{},
		workCtx:  map[string]*workReg{},
	}
	e.ctx, e.cancel = context.WithCancel(context.Background())
	e.initWorkflows()
	e.initDeep()
	// The process manager owns background-process leases under
	// <stateDir>/procs; without a state dir there is nowhere durable to
	// put logs, so background mode reports capability_missing.
	if cfg.StateDir != "" {
		e.procs = newProcManager(e, filepath.Join(cfg.StateDir, "procs"))
	}
	// The engine owns its registry so the runtime-provided tools are
	// available without mutating the caller's: read_blob with a blob
	// store, skill with a catalog, and the process tools with a process
	// manager (task is deep's sub-agent capability, deephost.go).
	{
		reg := tool.NewRegistry()
		for _, t := range cfg.Tools.All() {
			if err := reg.Register(t); err != nil {
				return nil, err
			}
		}
		registerDefault := func(t tool.Tool) error {
			if _, taken := reg.Get(t.Spec().Name); taken {
				return nil
			}
			return reg.Register(t)
		}
		defaults := []tool.Tool{
			e.historySearchTool(),
			e.handoffTool(), // hosts may bring their own (platform sessions)
			e.askUserTool(),
		}
		if cfg.Interpreter != nil {
			defaults = append(defaults, e.interpTool())
		}
		if cfg.Blobs != nil {
			defaults = append(defaults, e.readBlobTool())
		}
		if cfg.Skills != nil {
			e.skillCat.Store(cfg.Skills) // the skill tool is deep's capability (deephost.go)
			if cfg.SkillWriter != nil {
				defaults = append(defaults, e.skillWriteTool())
			}
		}
		if e.procs != nil {
			defaults = append(defaults, e.bashOutputTool(), e.killProcessTool())
		}
		for _, t := range defaults {
			if err := registerDefault(t); err != nil {
				return nil, err
			}
		}
		e.tools = reg
	}
	// Validate every configured graph against the runtime registries.
	for name, g := range cfg.Graphs {
		reg := e.graphRegistry()
		if err := graph.Validate(g, reg); err != nil {
			return nil, fmt.Errorf("graph %q: %w", name, err)
		}
	}
	if err := e.recover(ctx); err != nil {
		return nil, err
	}
	e.wg.Add(1)
	go e.scheduler()
	if cfg.MultiInstance {
		lv, _ := e.liveness() // checked by recover
		go e.liveLoop(lv)
		e.wg.Add(1)
		go e.crossLoop()
	}
	if cfg.Guard != nil {
		// Not part of wg: losing the guard closes the engine, and Close
		// waits on wg — counting this goroutine would self-deadlock.
		go func() {
			select {
			case <-e.ctx.Done():
			case <-cfg.Guard:
				e.log.Warn("coordinator guard lost; engine closing")
				e.Close()
			}
		}()
	}
	return e, nil
}

// transact wraps store.Transact; with an EventSink the events appended
// inside the transaction reach it once it commits.
func (e *Engine) transact(ctx context.Context, fn func(store.Tx) error) error {
	if e.cfg.EventSink == nil {
		return e.store.Transact(ctx, fn)
	}
	// Events appended inside the tx reach the sink only after it commits;
	// a store that retries fn starts each attempt with an empty buffer.
	var buf []schema.Event
	err := e.store.Transact(ctx, func(tx store.Tx) error {
		buf = buf[:0]
		e.sinkPend.Store(tx, &buf)
		defer e.sinkPend.Delete(tx)
		return fn(tx)
	})
	if err == nil {
		for _, ev := range buf {
			e.cfg.EventSink(ev.Scope, ev)
		}
	}
	return err
}

// readTx runs fn against a read-only transaction when the store supports
// it (optional interface), falling back to Transact.
type readTransactor interface {
	Read(ctx context.Context, fn func(store.Tx) error) error
}

func (e *Engine) readTx(ctx context.Context, fn func(store.Tx) error) error {
	if rt, ok := e.store.(readTransactor); ok {
		return rt.Read(ctx, fn)
	}
	return e.store.Transact(ctx, fn)
}

// saver is the engine's kernel checkpointer for scope (one thread per
// run, fenced by run claims: no leases), sealed with CheckpointKey.
func (e *Engine) saver(scope string) checkpoint.Saver {
	s := checkpoint.Saver(storesaver.New(e.store, scope, storesaver.WithoutLeases()))
	if e.cfg.CheckpointKey != nil {
		s, _ = checkpoint.Encrypted(s, e.cfg.CheckpointKey) // key checked at New
	}
	return s
}

// now returns the configured time.
func (e *Engine) now() time.Time { return e.cfg.Clock() }

// notify wakes the scheduler.
func (e *Engine) notify() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}

// --- scheduler --------------------------------------------------------------

func (e *Engine) scheduler() {
	defer e.wg.Done()
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for n := 0; ; n++ {
		e.claimAll()
		e.sweepExpired()
		if n%25 == 0 { // ~5 s
			e.sweepSubagentWaits()
		}
		select {
		case <-e.ctx.Done():
			return
		case <-e.wake:
		case <-tick.C:
		}
	}
}

// sweepExpired expires pending approvals past their TTL. Each expiry
// denies the call, emits approval.resolved and re-queues the run when no
// approval remains pending.
func (e *Engine) sweepExpired() {
	var aps []store.ApprovalRecord
	if err := e.readTx(e.ctx, func(tx store.Tx) error {
		var err error
		aps, err = tx.Approvals().ListExpired(e.ctx, "", e.now())
		return err
	}); err != nil || len(aps) == 0 {
		return
	}
	for _, ap := range aps {
		e.expireApproval(ap.Scope, ap.CallID)
	}
}

// expireApproval resolves one approval as expired.
func (e *Engine) expireApproval(scope, callID string) {
	var runID string
	// transactRetry is safe: every attempt re-reads the approval and
	// no-ops once it is decided; the remaining conflicts are CAS losses
	// on the sibling call/run rows inside settleApprovalTx.
	err := e.transactRetry(e.ctx, func() { runID = "" }, func(tx store.Tx) error {
		ap, err := tx.Approvals().Get(e.ctx, scope, callID)
		if err != nil {
			return err
		}
		if ap.Decision != store.ApprovalPending {
			return nil
		}
		if ap.ExpiresAt == nil || e.now().Before(*ap.ExpiresAt) {
			return nil // not yet expired
		}
		if _, err := tx.Approvals().Decide(e.ctx, scope, callID,
			store.ApprovalExpired, "ttl", ap.Version, e.now()); err != nil {
			return err
		}
		runID, err = e.settleApprovalTx(e.ctx, tx, ap, store.ApprovalExpired,
			"ttl", "nobody approved this call within the approval time limit, so it did not run. Do not retry it; continue without it, or tell the user it needs their approval.", nil, nil)
		return err
	})
	if err != nil {
		e.log.Error("approval expiry", "call", callID, "err", err)
		return
	}
	if runID != "" {
		e.publishRunEvents(scope, runID)
		e.notify()
	}
}

// claimAll claims queued runs while worker slots are free.
func (e *Engine) claimAll() {
	for {
		select {
		case e.sem <- struct{}{}:
		default:
			return
		}
		run, ok, err := e.claimNext(e.ctx)
		if err != nil {
			e.log.Error("claim", "err", err)
			<-e.sem
			return
		}
		if !ok {
			<-e.sem
			return
		}
		e.wg.Add(1)
		go e.worker(run.Scope, run.ID)
	}
}

// claimNext atomically takes the oldest queued run (any scope), stamping
// owner_epoch and running status via version CAS.
func (e *Engine) claimNext(ctx context.Context) (store.RunRecord, bool, error) {
	var claimed store.RunRecord
	ok := false
	err := e.transact(ctx, func(tx store.Tx) error {
		runs, err := tx.Runs().ListByStatus(ctx, "", []string{store.RunQueued})
		if err != nil || len(runs) == 0 {
			return err
		}
		run := runs[0]
		oldStatus := run.Status
		run.Status = store.RunRunning
		run.OwnerEpoch = e.epoch
		run.UpdatedAt = e.now()
		if err := tx.Runs().Update(ctx, &run, run.Version); err != nil {
			// Lost the race; try the next run next pass.
			if schema.CodeOf(err) == schema.CodeStateConflict {
				return nil
			}
			return err
		}
		if err := e.appendEventTx(tx, &schema.Event{
			Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID,
			Type: schema.EventRunStateChanged,
			Data: eventData(stateChangedData{From: oldStatus, To: store.RunRunning}),
		}); err != nil {
			return err
		}
		claimed = run
		ok = true
		return nil
	})
	return claimed, ok, err
}

// --- recovery ---------------------------------------------------------------

// recover re-queues every non-terminal, non-waiting run (any scope) and
// reconciles calls left dispatching.
func (e *Engine) recover(ctx context.Context) error {
	if err := e.transact(ctx, func(tx store.Tx) error {
		var err error
		e.epoch, err = tx.Meta().NextEpoch(ctx)
		return err
	}); err != nil {
		return err
	}
	if e.cfg.MultiInstance {
		// alive before looking at others' runs, so no peer recovers ours
		lv, err := e.liveness()
		if err != nil {
			return err
		}
		if err := lv.Heartbeat(ctx, e.epoch, e.now().Add(e.leaseTTL())); err != nil {
			return err
		}
	}
	live, err := e.liveOthers(ctx)
	if err != nil {
		return err
	}

	var runs []store.RunRecord
	if err := e.readTx(ctx, func(tx store.Tx) error {
		var err error
		runs, err = tx.Runs().ListByStatus(ctx, "",
			[]string{store.RunQueued, store.RunRunning, store.RunDraining})
		return err
	}); err != nil {
		return err
	}

	for _, run := range runs {
		if ownedByLive(run, live) {
			continue // another live engine is executing it
		}
		if err := e.recoverRun(ctx, run); err != nil {
			return err
		}
	}
	// Reconcile background-process leases the previous incarnation left
	// running (their owner epoch died with it).
	if e.procs != nil {
		e.procs.recoverLeasesExcept(ctx, live)
	}
	e.notify()
	return nil
}

// recoverRun reconciles one crashed run: dispatching calls are reset
// (read_only / idempotent → prepared), reconciled (RecoverableTool) or
// marked unknown which parks the run in waiting(reconcile); then the run
// is re-queued unless it needs reconciliation.
func (e *Engine) recoverRun(ctx context.Context, run store.RunRecord) error {
	var calls []store.CallRecord
	if err := e.readTx(ctx, func(tx store.Tx) error {
		var err error
		calls, err = tx.Calls().ListByRun(ctx, run.Scope, run.ID)
		return err
	}); err != nil {
		return err
	}

	// Reconcile calls left dispatching. RecoverableTool.Reconcile runs
	// outside the write tx.
	type recon struct {
		call store.CallRecord
		res  *tool.Result
		act  string // prepared | succeeded | unknown
	}
	var recons []recon
	for _, c := range calls {
		if c.Status != store.CallDispatching {
			continue
		}
		// registry or harness tool (deep's task, file tools, ...)
		t, _ := e.toolFor(run.Definition, c.Name)
		var spec tool.Spec
		if t != nil {
			spec = t.Spec()
		}
		rc := recon{call: c, act: "unknown"}
		switch {
		case spec.Effect == tool.EffectReadOnly || spec.Idempotent:
			rc.act = "prepared" // safe to retry with a fresh attempt
		case t != nil:
			if rt, ok := t.(tool.RecoverableTool); ok {
				wd, werr := e.runWorkdir(run.Definition)
				if werr != nil {
					rc.act = "unknown" // the run's directory is gone: let a human decide
					recons = append(recons, rc)
					continue
				}
				r, known, err := rt.Reconcile(ctx, tool.Call{
					RunID: c.RunID, CallID: c.CallID, Input: c.Input,
					Workdir: wd,
				})
				if err == nil && known {
					res := r
					rc.res = &res
					rc.act = "succeeded"
				}
			}
		}
		recons = append(recons, rc)
	}
	if len(recons) == 0 && run.Status == store.RunQueued && run.OwnerEpoch == 0 {
		return nil // untouched queued run
	}

	return e.transact(ctx, func(tx store.Tx) error {
		// another engine may have recovered (or resumed) it meanwhile
		if cur, err := tx.Runs().Get(ctx, run.Scope, run.ID); err != nil {
			return err
		} else if cur.OwnerEpoch != run.OwnerEpoch || cur.Status != run.Status {
			return nil
		}
		needsReconcile := false
		for _, rc := range recons {
			c := rc.call
			switch rc.act {
			case "prepared":
				c.Status = store.CallPrepared
				c.UpdatedAt = e.now()
				if err := tx.Calls().Update(ctx, &c); err != nil {
					return err
				}
			case "succeeded":
				c.Status = store.CallSucceeded
				c.Result = rc.res
				c.Note = "reconciled"
				c.UpdatedAt = e.now()
				if err := tx.Calls().Update(ctx, &c); err != nil {
					return err
				}
				if err := e.appendEventTx(tx, &schema.Event{
					Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID,
					Type: schema.EventToolCompleted,
					Data: eventData(toolData{CallID: c.CallID, Name: c.Name,
						Idx: c.Idx, Attempt: c.Attempt, Note: "reconciled"}),
				}); err != nil {
					return err
				}
			default: // unknown
				c.Status = store.CallUnknown
				c.UpdatedAt = e.now()
				if err := tx.Calls().Update(ctx, &c); err != nil {
					return err
				}
				needsReconcile = true
				if err := e.appendEventTx(tx, &schema.Event{
					Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID,
					Type: schema.EventToolUnknown,
					Data: eventData(toolData{CallID: c.CallID, Name: c.Name,
						Idx: c.Idx, Attempt: c.Attempt}),
				}); err != nil {
					return err
				}
			}
		}
		fresh, err := tx.Runs().Get(ctx, run.Scope, run.ID)
		if err != nil {
			return err
		}
		if needsReconcile {
			if err := e.setStatusTx(tx, &fresh, store.RunWaiting, store.WaitReconcile, ""); err != nil {
				return err
			}
		} else {
			fresh.OwnerEpoch = 0
			if err := e.setStatusTx(tx, &fresh, store.RunQueued, "", ""); err != nil {
				return err
			}
		}
		fresh.UpdatedAt = e.now()
		return tx.Runs().Update(ctx, &fresh, fresh.Version)
	})
}

// --- shared tx helpers ------------------------------------------------------

// setStatusTx moves a run to a new status and emits run.state_changed.
func (e *Engine) setStatusTx(tx store.Tx, run *store.RunRecord, status, waitReason, reason string) error {
	if run.Status == status && run.WaitReason == waitReason {
		return nil
	}
	from := run.Status
	run.Status = status
	run.WaitReason = waitReason
	return e.appendEventTx(tx, &schema.Event{
		Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID,
		Type: schema.EventRunStateChanged,
		Data: eventData(stateChangedData{From: from, To: status,
			WaitReason: waitReason, Reason: reason}),
	})
}

// appendEventTx persists an event inside tx. A failed append fails the
// transaction: the event log is what watchers, SSE replay and the run
// view read, so a state change must never commit without its event.
func (e *Engine) appendEventTx(tx store.Tx, ev *schema.Event) error {
	if ev.OccurredAt.IsZero() {
		ev.OccurredAt = e.now()
	}
	seq, err := tx.Events().Append(e.ctx, ev)
	if err != nil {
		return fmt.Errorf("append %s event: %w", ev.Type, err)
	}
	if e.cfg.EventSink != nil {
		if p, ok := e.sinkPend.Load(tx); ok {
			cp := *ev
			cp.Seq = seq
			*p.(*[]schema.Event) = append(*p.(*[]schema.Event), cp)
		}
	}
	return nil
}

// recordEvent persists ev in its own transaction (out-of-band events that
// are not part of a state-changing commit, e.g. model.fallback) then fans
// it out to live watchers.
func (e *Engine) recordEvent(ev *schema.Event) {
	if err := e.transact(e.ctx, func(tx store.Tx) error {
		return e.appendEventTx(tx, ev)
	}); err != nil {
		e.log.Error("event persist failed", "type", ev.Type, "run", ev.RunID, "err", err)
		return
	}
	// in seq order with the run's other events (a direct fan-out could
	// overtake an event committed just before it)
	e.publishRunEvents(ev.Scope, ev.RunID)
}

// publishEvent fans a persisted event out to live watchers. Call it after
// the committing transaction returns.
func (e *Engine) publishEvent(ev *schema.Event) {
	e.subsMu.Lock()
	defer e.subsMu.Unlock()
	for _, s := range e.subs[ev.RunID] {
		s.enqueue(*ev)
	}
}

// publishRunEvents fans out events persisted since the last flush. It must
// be called after the committing transaction returns; provisional events
// bypass it and go through publishEvent directly.
func (e *Engine) publishRunEvents(scope, runID string) {
	e.subsMu.Lock()
	after := e.pubSeq[runID]
	hasSubs := len(e.subs[runID]) > 0
	e.subsMu.Unlock()
	if !hasSubs {
		return // nobody here fans this run out (a later subscriber replays the backlog itself)
	}
	evs, err := e.store.ReadEvents(e.ctx, store.EventQuery{Scope: scope, RunID: runID, AfterSeq: after})
	if err != nil {
		return
	}
	e.subsMu.Lock()
	defer e.subsMu.Unlock()
	// concurrent publishers: deliver each seq once and in order — skip
	// what another publisher already delivered, stop at a hole (that event
	// is not visible yet; its own publisher delivers it and what follows)
	for i := range evs {
		cur := e.pubSeq[runID]
		if evs[i].Seq <= cur {
			continue
		}
		if cur > 0 && evs[i].Seq != cur+1 {
			break
		}
		e.pubSeq[runID] = evs[i].Seq
		for _, s := range e.subs[runID] {
			s.enqueue(evs[i])
		}
	}
}

// workCancel registers/cancels per-run in-flight work contexts.
// workReg is one worker's registration: a worker that exits after a new
// worker took the same run over must not remove the newer registration.
type workReg struct{ cancel context.CancelFunc }

// registerWork makes cancel the run's current in-flight work. A worker
// this engine still runs for the run is superseded and stopped: the run
// was re-queued under it (a cancel or interrupt from another engine) and
// claimed again before the old worker noticed — left registered-over, it
// could never be cancelled and would block Close.
func (e *Engine) registerWork(runID string, cancel context.CancelFunc) *workReg {
	r := &workReg{cancel: cancel}
	e.workMu.Lock()
	old := e.workCtx[runID]
	e.workCtx[runID] = r
	e.workMu.Unlock()
	if old != nil {
		old.cancel()
	}
	return r
}

// unregisterWork drops reg (and the run's work scope) if it is still the
// run's current registration.
func (e *Engine) unregisterWork(runID string, reg *workReg) {
	e.workMu.Lock()
	if e.workCtx[runID] == reg {
		delete(e.workCtx, runID)
		delete(e.workScope, runID)
		e.turnMetas.take(runID)
		e.stepEvents.take(runID)
	}
	e.workMu.Unlock()
}

func (e *Engine) cancelWork(runID string) {
	e.workMu.Lock()
	if r, ok := e.workCtx[runID]; ok {
		r.cancel()
	}
	e.workMu.Unlock()
}

// ResolveModel returns the registered model for name ("" = the default).
func (e *Engine) ResolveModel(name string) (model.Model, error) { return e.resolveModel(name) }

// resolveModel picks the model named by def or the default.
func (e *Engine) resolveModel(name string) (model.Model, error) {
	if name == "" {
		name = e.cfg.DefaultModel
	}
	e.modelMu.RLock()
	m, ok := e.models[name]
	e.modelMu.RUnlock()
	if ok {
		return m, nil
	}
	return nil, schema.Errorf(schema.CodeCapabilityMissing, "model %q is not registered", name)
}

func copyModels(in map[string]model.Model) map[string]model.Model {
	out := make(map[string]model.Model, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// SetModel registers (or replaces) a model under name at run time. Runs
// resolve their model on every turn, so they pick the change up at their next
// model call.
func (e *Engine) SetModel(name string, m model.Model) {
	e.modelMu.Lock()
	e.models[name] = m
	e.modelMu.Unlock()
}

// RemoveModel unregisters a model. A run that still names it fails its next
// model call with capability_missing; the default model can be removed too
// (calls then fail the same way until it is registered again).
func (e *Engine) RemoveModel(name string) {
	e.modelMu.Lock()
	delete(e.models, name)
	e.modelMu.Unlock()
}

// ModelNames lists the registered model names.
func (e *Engine) ModelNames() []string {
	e.modelMu.RLock()
	defer e.modelMu.RUnlock()
	out := make([]string, 0, len(e.models))
	for n := range e.models {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// Closed reports whether Close has been called.
func (e *Engine) Closed() bool { return e.ctx.Err() != nil }

// Tools returns the engine's tool registry, including runtime-provided
// tools (read_blob, skill, …) registered at Open.
func (e *Engine) Tools() *tool.Registry { return e.tools }

// ToolCatalog lists every tool a definition may name: the registry's,
// then the assembled capabilities' (deep's task and background task
// tools) — for tool pickers and effect lookups.
func (e *Engine) ToolCatalog() []tool.Tool {
	out := e.tools.All()
	for _, t := range e.capabilityTools() {
		if _, taken := e.tools.Get(t.Spec().Name); !taken {
			out = append(out, t)
		}
	}
	return out
}

// capabilityTools are the assembled capabilities' tools: deep's task and
// background task tools, the skill tool with a skill catalog, the memory
// tools with a memory store.
func (e *Engine) capabilityTools() []tool.Tool {
	out := deep.SubAgentTools()
	if e.cfg.Skills != nil {
		out = append(out, skills.Tool(func(context.Context, tool.Call) *skills.Catalog { return e.Skills() }))
	}
	if e.cfg.Memory != nil {
		out = append(out, memory.Tools(memoryToolsConfig(e.cfg.Memory))...)
	}
	return out
}

// LookupTool finds a tool of ToolCatalog by name.
func (e *Engine) LookupTool(name string) (tool.Tool, bool) {
	if t, ok := e.tools.Get(name); ok {
		return t, true
	}
	for _, t := range e.capabilityTools() {
		if t.Spec().Name == name {
			return t, true
		}
	}
	return nil, false
}

// CheckDefinition reports why this instance cannot run def
// (Config.CheckDefinition); nil = runnable.
func (e *Engine) CheckDefinition(def agent.Definition) error {
	if err := e.deep.Check(def); err != nil {
		return err
	}
	if e.cfg.CheckDefinition == nil {
		return nil
	}
	return e.cfg.CheckDefinition(def)
}

// SetHooks swaps the tool-hook runner (nil disables); the worker reads
// it under hookMu so a reload takes effect on the next tool call.
func (e *Engine) SetHooks(h HookRunner) {
	e.hookMu.Lock()
	defer e.hookMu.Unlock()
	e.cfg.Hooks = h
}

// ReadEvents pages persisted events for a run (JSON paging path).
func (e *Engine) ReadEvents(ctx context.Context, runID string, afterSeq int64, limit int) ([]schema.Event, error) {
	scope := ScopeOf(ctx)
	return e.store.ReadEvents(ctx, store.EventQuery{
		Scope: scope, RunID: runID, AfterSeq: afterSeq, Limit: limit})
}

// Close stops the scheduler, aborts in-flight work (runs stay untouched in
// the store so recovery can resume them next Open), waits for workers and
// then reaps background processes: managed ones are killed, leases marked
// lost — the procs no longer have an owner.
func (e *Engine) Close() error {
	e.cancel()
	e.workMu.Lock()
	for _, r := range e.workCtx {
		r.cancel()
	}
	e.workMu.Unlock()
	e.wg.Wait()
	if e.procs != nil {
		e.procs.shutdown()
	}
	e.subsMu.Lock()
	for _, subs := range e.subs {
		for _, s := range subs {
			s.close()
		}
	}
	e.subs = map[string][]*subscription{}
	e.subsMu.Unlock()
	return e.deep.Close()
}

var errDiscard = errors.New("runtime: decision discarded")
