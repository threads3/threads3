package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/kernel/checkpoint"
)

// view is a checkpoint's records, folded.
type view struct {
	results       map[string]taskResult
	interrupts    map[string][]interruptRec
	resumes       map[string][]json.RawMessage
	keyed         map[string]map[string]json.RawMessage // task → InterruptFor key → answer
	static        *interruptRec
	staticResumed bool
	ran           []string
	// open: a BeginEffect mark without outcome (effect info); reconcile:
	// the verdict given since the last mark.
	open      map[string]json.RawMessage
	reconcile map[string]*Reconcile
	// journal: sub-step results per task (Journal)
	journal map[string]map[string]json.RawMessage
	// step: the result of a step's only task, not stored yet — commit
	// stores it with the next checkpoint (checkpoint.StepCommitter)
	step *pendingStep
}

// pendingStep is a finished task whose result record waits for commit.
type pendingStep struct {
	taskID string
	raw    json.RawMessage
	hooks  []any
	after  []func()
	// noop: no writes, hooks or callbacks — the step may be held
	// (lazySaver) until the invocation's next write
	noop bool
}

func viewOf(recs []checkpoint.Record) view {
	v := view{results: map[string]taskResult{}, interrupts: map[string][]interruptRec{}, resumes: map[string][]json.RawMessage{},
		keyed: map[string]map[string]json.RawMessage{},
		open:  map[string]json.RawMessage{}, reconcile: map[string]*Reconcile{}, journal: map[string]map[string]json.RawMessage{}}
	for _, rec := range recs {
		switch rec.Kind {
		case checkpoint.KindResult:
			var tr taskResult
			if json.Unmarshal(rec.Data, &tr) == nil {
				v.results[rec.TaskID] = tr
			}
		case checkpoint.KindInterrupt:
			var ir interruptRec
			if json.Unmarshal(rec.Data, &ir) != nil {
				continue
			}
			if rec.TaskID == "" {
				v.static = &ir
			} else {
				v.interrupts[rec.TaskID] = append(v.interrupts[rec.TaskID], ir)
			}
		case checkpoint.KindResume:
			if rec.TaskID == "" {
				v.staticResumed = true
			} else {
				v.resumes[rec.TaskID] = append(v.resumes[rec.TaskID], rec.Data)
			}
		case checkpoint.KindResumeKeyed:
			var kr keyedResume
			if json.Unmarshal(rec.Data, &kr) == nil {
				if v.keyed[rec.TaskID] == nil {
					v.keyed[rec.TaskID] = map[string]json.RawMessage{}
				}
				v.keyed[rec.TaskID][kr.Key] = kr.Value
			}
		case checkpoint.KindStarted:
			v.open[rec.TaskID] = rec.Data
			delete(v.reconcile, rec.TaskID)
		case checkpoint.KindAbandoned:
			delete(v.open, rec.TaskID)
		case checkpoint.KindReconcile:
			var r Reconcile
			if json.Unmarshal(rec.Data, &r) == nil {
				delete(v.open, rec.TaskID)
				v.reconcile[rec.TaskID] = &r
			}
		case checkpoint.KindJournal:
			var j journalRec
			if json.Unmarshal(rec.Data, &j) == nil {
				if v.journal[rec.TaskID] == nil {
					v.journal[rec.TaskID] = map[string]json.RawMessage{}
				}
				v.journal[rec.TaskID][j.Key] = j.Value
			}
		}
	}
	return v
}

// unknown reports whether t's last attempt died inside a side effect.
func (v view) unknown(t checkpoint.Task) bool {
	if _, done := v.results[t.ID]; done {
		return false
	}
	_, open := v.open[t.ID]
	return open
}

// keyedResume is the record of an answer to an InterruptFor pause.
type keyedResume struct {
	Key   string          `json:"key"`
	Value json.RawMessage `json:"value"`
}

// waiting reports whether task t waits for a resume value: an ordered
// pause without its answer, or a keyed pause (always the task's latest,
// a task stops at its first unanswered pause) whose key has none.
func (v view) waiting(t checkpoint.Task) bool {
	if _, done := v.results[t.ID]; done {
		return false
	}
	if v.unknown(t) {
		return true
	}
	irs := v.interrupts[t.ID]
	ordered := 0
	for _, ir := range irs {
		if ir.Key == "" {
			ordered++
		}
	}
	if ordered > len(v.resumes[t.ID]) {
		return true
	}
	if n := len(irs); n > 0 && irs[n-1].Key != "" {
		_, answered := v.keyed[t.ID][irs[n-1].Key]
		return !answered
	}
	return false
}

func (v view) pendingInterrupts(cp *frame) bool {
	return slices.ContainsFunc(cp.Next, v.waiting)
}

func (v view) list(cp *frame) []PendingInterrupt {
	var out []PendingInterrupt
	if v.static != nil && !v.staticResumed {
		var nodes []string
		for _, t := range cp.Next {
			nodes = append(nodes, t.Node)
		}
		node := ""
		if len(nodes) > 0 {
			node = nodes[0]
		}
		out = append(out, PendingInterrupt{ID: cp.ID + "#" + v.static.When, Node: node, Static: v.static.When})
	}
	for _, t := range cp.Next {
		if v.unknown(t) {
			val, _ := json.Marshal(map[string]any{"outcome_unknown": true, "effect": v.open[t.ID]})
			out = append(out, PendingInterrupt{ID: t.ID + "#unknown", Node: t.Node, TaskID: t.ID, Value: val, Unknown: true})
			continue
		}
		if !v.waiting(t) {
			continue
		}
		irs := v.interrupts[t.ID]
		ir := irs[len(irs)-1]
		if ir.Key != "" {
			out = append(out, PendingInterrupt{ID: t.ID + "#" + ir.Key, Node: t.Node, TaskID: t.ID, Value: ir.Value, key: ir.Key})
			continue
		}
		id := fmt.Sprintf("%s#%d", t.ID, ir.Index)
		if len(ir.Nested) == 0 {
			out = append(out, PendingInterrupt{ID: id, Node: t.Node, TaskID: t.ID, Value: ir.Value})
			continue
		}
		// a subgraph node: its pauses, addressed through this task
		for _, n := range ir.Nested {
			n.Namespace = append([]string{t.Node + ":" + t.ID}, n.Namespace...)
			n.parent, n.sub = id, n.ID
			n.ID = id + "/" + n.ID
			n.TaskID = t.ID
			out = append(out, n)
		}
	}
	return out
}

func (r *Runnable) paused(cp *frame, v view, emit func(Event)) *Result {
	res := &Result{State: cp.state(), CheckpointID: cp.ID, Step: cp.Step, Interrupts: v.list(cp)}
	emit(Event{Kind: EventInterrupt, Step: cp.Step, Interrupts: res.Interrupts})
	return res
}

func (r *Runnable) putRec(ctx context.Context, cp *frame, taskID, kind string, data any) error {
	raw, err := json.Marshal(data)
	if err != nil {
		return err
	}
	return r.sv(ctx).PutRecord(ctx, cp.ThreadID, cp.ID, checkpoint.Record{TaskID: taskID, Kind: kind, Data: raw})
}

// putResult records a task result, with the task's OnCommit hooks in the
// same transaction.
func (r *Runnable) putResult(ctx context.Context, cp *frame, taskID string, res *taskResult, hooks []any) error {
	if len(hooks) == 0 {
		return r.putRec(ctx, cp, taskID, checkpoint.KindResult, res)
	}
	if err := r.canCommit(taskID); err != nil {
		return err
	}
	raw, err := json.Marshal(res)
	if err != nil {
		return err
	}
	return r.sv(ctx).(checkpoint.Committer).PutRecordWith(ctx, cp.ThreadID, cp.ID, checkpoint.Record{TaskID: taskID, Kind: checkpoint.KindResult, Data: raw}, hooks)
}

// canCommit reports whether the saver can run a task's OnCommit hooks.
func (r *Runnable) canCommit(taskID string) error {
	if _, ok := r.saver.(checkpoint.Committer); !ok {
		return fmt.Errorf("kernel: task %s used OnCommit but the checkpointer has no transactions", taskID)
	}
	return nil
}

func (r *Runnable) applyResume(ctx context.Context, cp *frame, in *Input) error {
	recs, err := r.sv(ctx).Records(ctx, cp.ThreadID, cp.ID)
	if err != nil {
		return err
	}
	v := viewOf(recs)
	pending := v.list(cp)
	if len(pending) == 0 {
		return fmt.Errorf("thread %q: %w", cp.ThreadID, ErrNoInterrupt)
	}
	dynamic := 0
	for _, it := range pending {
		if it.Static == "" || it.parent != "" {
			dynamic++
		}
	}
	if in.resumeEach == nil && dynamic > 1 {
		return fmt.Errorf("kernel: %d interrupts pending; use ResumeEach", dynamic)
	}
	nested := map[string]map[string]json.RawMessage{} // task → subgraph pause id → answer
	var nestedOrder []string
	for _, it := range pending {
		if it.Static != "" && it.parent == "" {
			continue // resumed by the loop
		}
		var val json.RawMessage
		switch {
		case in.resumeEach != nil:
			x, ok := in.resumeEach[it.ID]
			if !ok {
				continue
			}
			val = x
		default:
			val = *in.resume
		}
		if it.parent != "" {
			// answered inside the subgraph: the node gets {pause id: answer}
			if nested[it.TaskID] == nil {
				nested[it.TaskID] = map[string]json.RawMessage{}
				nestedOrder = append(nestedOrder, it.TaskID)
			}
			nested[it.TaskID][it.sub] = val
			continue
		}
		kind := checkpoint.KindResume
		switch {
		case it.Unknown:
			var rc Reconcile
			if err := json.Unmarshal(val, &rc); err != nil {
				return fmt.Errorf("kernel: %s needs a Reconcile verdict: %w", it.ID, err)
			}
			kind = checkpoint.KindReconcile
		case it.key != "":
			kind = checkpoint.KindResumeKeyed
			raw, err := json.Marshal(keyedResume{Key: it.key, Value: val})
			if err != nil {
				return err
			}
			val = raw
		}
		if err := r.sv(ctx).PutRecord(ctx, cp.ThreadID, cp.ID, checkpoint.Record{TaskID: it.TaskID, Kind: kind, Data: val}); err != nil {
			return err
		}
	}
	for _, task := range nestedOrder {
		if err := r.putRec(ctx, cp, task, checkpoint.KindResume, nested[task]); err != nil {
			return err
		}
	}
	return nil
}

func (r *Runnable) inputCheckpoint(ctx context.Context, thread string, base *frame, ws []Write) (*frame, error) {
	var vs vals
	step, parent := 0, ""
	if base != nil {
		vs, step, parent = base.vals, base.Step+1, base.ID
	}
	cws, err := toCk(ws)
	if err != nil {
		return nil, err
	}
	vs, err = r.apply(vs, [][]checkpoint.Write{cws})
	if err != nil {
		return nil, err
	}
	next, err := r.schedule(step, []ranTask{{node: START}}, State{values: vs})
	if err != nil {
		return nil, err
	}
	cp := &frame{Checkpoint: &checkpoint.Checkpoint{ThreadID: thread, ID: id.New("ckpt"), ParentID: parent, Step: step, Source: checkpoint.SourceInput, Next: next, CreatedAt: time.Now().UTC()}, vals: vs}
	return cp, r.putCheckpoint(ctx, cp, base)
}

// apply folds write groups (one per task, in order) into vs.
func (r *Runnable) apply(vs vals, groups [][]checkpoint.Write) (vals, error) {
	out := make(vals, len(vs))
	for k, v := range vs {
		out[k] = v
	}
	written := map[string]bool{}
	for _, ws := range groups {
		for _, w := range ws {
			ch := r.g.channels[w.Channel]
			if ch == nil {
				return nil, fmt.Errorf("%w: unknown channel %q", ErrInvalidUpdate, w.Channel)
			}
			if written[w.Channel] && !ch.reduced() {
				return nil, fmt.Errorf("%w: channel %q written twice in one step without a reducer", ErrInvalidUpdate, w.Channel)
			}
			nv, err := ch.reduce(out[w.Channel], w.Value)
			if err != nil {
				return nil, fmt.Errorf("%w: %v", ErrInvalidUpdate, err)
			}
			out[w.Channel] = nv
			written[w.Channel] = true
		}
	}
	return out, nil
}

type ranTask struct {
	node string
	res  taskResult
}

// schedule computes the tasks of step from the tasks that just ran.
func (r *Runnable) schedule(step int, ran []ranTask, st State) (tasks []checkpoint.Task, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("kernel: route panicked: %v", p)
		}
	}()
	seen := map[string]bool{}
	var out []checkpoint.Task
	add := func(from, node string) error {
		if node == END {
			return nil
		}
		if r.g.nodes[node] == nil {
			return fmt.Errorf("kernel: %s routed to unknown node %q", from, node)
		}
		if !seen[node] {
			seen[node] = true
			out = append(out, checkpoint.Task{Node: node})
		}
		return nil
	}
	send := func(from string, s checkpoint.Task) error {
		if r.g.nodes[s.Node] == nil {
			return fmt.Errorf("kernel: %s sent to unknown node %q", from, s.Node)
		}
		out = append(out, checkpoint.Task{Node: s.Node, Writes: s.Writes})
		return nil
	}
	for _, t := range ran {
		if t.res.Parent != nil {
			continue
		}
		if len(t.res.Goto) > 0 || len(t.res.Send) > 0 {
			for _, n := range t.res.Goto {
				if err := add(t.node, n); err != nil {
					return nil, err
				}
			}
			for _, s := range t.res.Send {
				if err := send(t.node, s); err != nil {
					return nil, err
				}
			}
			continue
		}
		for _, to := range r.g.edges[t.node] {
			if err := add(t.node, to); err != nil {
				return nil, err
			}
		}
		for _, b := range r.g.branches[t.node] {
			if b.route != nil {
				to := b.route(st)
				if len(b.targets) > 0 && !slices.Contains(b.targets, to) {
					return nil, fmt.Errorf("kernel: route from %s returned %q, not one of %v", t.node, to, b.targets)
				}
				if err := add(t.node, to); err != nil {
					return nil, err
				}
				continue
			}
			for _, s := range b.send(st) {
				if len(b.targets) > 0 && !slices.Contains(b.targets, s.Node) {
					return nil, fmt.Errorf("kernel: send from %s addressed %q, not one of %v", t.node, s.Node, b.targets)
				}
				ws, err := toCk(s.Update)
				if err != nil {
					return nil, err
				}
				if err := send(t.node, checkpoint.Task{Node: s.Node, Writes: ws}); err != nil {
					return nil, err
				}
			}
		}
	}
	return r.finishTasks(step, out), nil
}

// finishTasks numbers a step's tasks and holds deferred nodes' tasks back
// while any other task is pending.
func (r *Runnable) finishTasks(step int, out []checkpoint.Task) []checkpoint.Task {
	others := slices.ContainsFunc(out, func(t checkpoint.Task) bool { return !r.g.nodes[t.Node].deferred })
	for i := range out {
		out[i].ID = fmt.Sprintf("%d:%s:%d", step, out[i].Node, i)
		out[i].Deferred = others && r.g.nodes[out[i].Node].deferred
	}
	return out
}

// runTasks runs every unfinished, non-waiting task of cp concurrently (at
// most r.workers at a time) and records each outcome as it ends. The first
// failure cancels the step's other tasks (errgroup-style); outcomes that
// were already recorded stay.
func (r *Runnable) runTasks(ctx context.Context, cp *frame, v *view, emit func(Event), left int) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var sem chan struct{}
	if r.workers > 0 {
		sem = make(chan struct{}, r.workers)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstErr error
	var todo []checkpoint.Task
	for _, t := range cp.Next {
		if _, done := v.results[t.ID]; !done && !v.waiting(t) && !t.Deferred {
			todo = append(todo, t)
		}
	}
	// a step's only task: its result is stored with the next checkpoint
	var ps *pendingStep
	if _, ok := r.saver.(checkpoint.StepCommitter); ok && len(todo) == 1 && len(cp.Next) == 1 {
		ps = &pendingStep{}
	}
	for _, t := range todo {
		answers := taskAnswers{resumes: v.resumes[t.ID], keyed: v.keyed[t.ID], reconcile: v.reconcile[t.ID], journal: v.journal[t.ID], left: left}
		run := func() {
			if sem != nil {
				select {
				case sem <- struct{}{}:
					defer func() { <-sem }()
				case <-ctx.Done():
					return
				}
			}
			if rc, _ := ctx.Value(runCtxKey{}).(*runCtx); rc != nil && rc.debug {
				emit(Event{Kind: EventTask, Step: cp.Step, Node: t.Node, TaskID: t.ID})
			}
			res, ir, err := r.runTask(ctx, cp, t, answers, emit, ps)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err != nil:
				if firstErr == nil {
					firstErr = err
					cancel(err)
				}
			case ir != nil:
				v.interrupts[t.ID] = append(v.interrupts[t.ID], *ir)
			default:
				v.results[t.ID] = *res
				emit(Event{Kind: EventUpdates, Step: cp.Step, Node: t.Node, TaskID: t.ID, Writes: fromCk(res.Writes), Cached: res.Cached})
			}
		}
		if len(todo) == 1 {
			run() // most steps run one task: no goroutine (and thread wake-up) per step
		} else {
			wg.Go(run)
		}
	}
	wg.Wait()
	if ps != nil && ps.taskID != "" {
		v.step = ps
	}
	if firstErr == nil && context.Cause(ctx) != nil {
		return context.Cause(ctx) // the run was cancelled while tasks waited for a slot
	}
	return firstErr
}

// taskAnswers is what a task's earlier attempts left it: answers to its
// pauses (ordered and keyed), a reconcile verdict and journaled sub-steps.
type taskAnswers struct {
	left      int // supersteps left before ErrRecursionLimit (TaskInfo.StepsLeft)
	resumes   []json.RawMessage
	keyed     map[string]json.RawMessage
	reconcile *Reconcile
	journal   map[string]json.RawMessage
}

func (r *Runnable) runTask(ctx context.Context, cp *frame, t checkpoint.Task, ans taskAnswers, emit func(Event), ps *pendingStep) (*taskResult, *interruptRec, error) {
	n := r.g.nodes[t.Node]
	st := cp.state()
	if len(t.Writes) > 0 {
		st = st.With(fromCk(t.Writes)...)
	}
	reconcile := ans.reconcile
	answered := len(ans.resumes) > 0 || len(ans.keyed) > 0
	var ckey string
	if n.cache != nil && r.cache != nil && !answered && reconcile == nil {
		ckey = cacheKey(t.Node, n.cache, st)
		if raw, ok, err := r.cache.Get(ctx, ckey); err == nil && ok {
			var res taskResult
			if json.Unmarshal(raw, &res) == nil {
				res.Cached = true
				return &res, nil, r.putResult(context.WithoutCancel(ctx), cp, t.ID, &res, nil)
			}
		}
	}
	p := n.retry
	wait := p.InitialInterval
	if wait <= 0 {
		wait = 500 * time.Millisecond
	}
	for attempt := 1; ; attempt++ {
		tc := &taskCtx{info: TaskInfo{ThreadID: cp.ThreadID, CheckpointID: cp.ID, TaskID: t.ID, Node: t.Node, Step: cp.Step, Attempt: attempt, StepsLeft: ans.left},
			resumes: ans.resumes, keyed: ans.keyed, emit: emit, reconcile: reconcile,
			begin: func(info json.RawMessage) error {
				return r.sv(ctx).PutRecord(ctx, cp.ThreadID, cp.ID, checkpoint.Record{TaskID: t.ID, Kind: checkpoint.KindStarted, Data: info})
			},
			journal: ans.journal,
			record: func(key string, value json.RawMessage) error {
				return r.putRec(context.WithoutCancel(ctx), cp, t.ID, checkpoint.KindJournal, journalRec{Key: key, Value: value})
			}}
		cmd, err := callNode(context.WithValue(ctx, taskCtxKey{}, tc), n.fn, st)
		if err != nil && tc.began && ctx.Err() == nil {
			// a known failure (or a pause) after BeginEffect: close the mark so
			// the task may run again; a cancellation leaves it unknown
			if cerr := r.sv(ctx).PutRecord(context.WithoutCancel(ctx), cp.ThreadID, cp.ID, checkpoint.Record{TaskID: t.ID, Kind: checkpoint.KindAbandoned, Data: json.RawMessage(`null`)}); cerr != nil {
				return nil, nil, cerr
			}
		}
		reconcile = nil // a verdict applies to the first attempt only
		if ie, ok := asInterrupt(err); ok {
			rec := interruptRec{Index: ie.index, Key: ie.key, Value: ie.value, Nested: ie.nested}
			return nil, &rec, r.putRec(context.WithoutCancel(ctx), cp, t.ID, checkpoint.KindInterrupt, rec)
		}
		if err == nil {
			res, err := resultOf(cmd)
			if err == nil && res.Parent != nil && ctx.Value(asSubgraphKey{}) != r {
				err = errors.New("Command.ToParent outside a subgraph")
			}
			if err != nil {
				return nil, nil, &NodeError{Node: t.Node, Err: err}
			}
			if ps != nil {
				// recorded by commit, with the next checkpoint
				if len(tc.hooks) > 0 {
					if err := r.canCommit(t.ID); err != nil {
						return nil, nil, err
					}
				}
				raw, err := json.Marshal(res)
				if err != nil {
					return nil, nil, err
				}
				*ps = pendingStep{taskID: t.ID, raw: raw, hooks: tc.hooks, after: tc.after,
					noop: len(res.Writes) == 0 && len(tc.hooks) == 0 && len(tc.after) == 0}
			} else {
				// a finished task is recorded even when its step is being cancelled
				if err := r.putResult(context.WithoutCancel(ctx), cp, t.ID, res, tc.hooks); err != nil {
					return nil, nil, err
				}
				for _, fn := range tc.after {
					fn()
				}
			}
			// results with OnCommit hooks or interrupt answers are never cached
			// (their domain writes and human input belong to this task)
			if ckey != "" && len(tc.hooks) == 0 && len(tc.resumes) == 0 {
				if raw, err := json.Marshal(res); err == nil {
					_ = r.cache.Put(context.WithoutCancel(ctx), ckey, raw, n.cache.TTL)
				}
			}
			return res, nil, nil
		}
		if ctx.Err() != nil || attempt >= p.MaxAttempts || (p.RetryOn != nil && !p.RetryOn(err)) {
			return nil, nil, &NodeError{Node: t.Node, Err: err}
		}
		select {
		case <-ctx.Done():
			return nil, nil, &NodeError{Node: t.Node, Err: ctx.Err()}
		case <-time.After(wait):
		}
		f := p.BackoffFactor
		if f <= 0 {
			f = 2
		}
		maxWait := p.MaxInterval
		if maxWait <= 0 {
			maxWait = 30 * time.Second
		}
		wait = min(time.Duration(float64(wait)*f), maxWait)
	}
}

func callNode(ctx context.Context, fn Node, st State) (cmd *Command, err error) {
	defer func() {
		if p := recover(); p != nil {
			if _, ok := p.(interface{ DurablePause() }); ok {
				panic(p)
			}
			err = fmt.Errorf("panic: %v\n%s", p, debug.Stack())
		}
	}()
	return fn(ctx, st)
}

func asInterrupt(err error) (*interruptErr, bool) {
	var ie *interruptErr
	ok := errors.As(err, &ie)
	return ie, ok
}

func resultOf(cmd *Command) (*taskResult, error) {
	res := &taskResult{}
	if cmd == nil {
		return res, nil
	}
	ws, err := toCk(cmd.Update)
	if err != nil {
		return nil, err
	}
	if cmd.ToParent {
		if len(cmd.Send) > 0 {
			return nil, errors.New("a Command to the parent graph cannot Send")
		}
		res.Parent = &parentCmd{Writes: ws, Goto: cmd.Goto}
		return res, nil
	}
	res.Writes, res.Goto = ws, cmd.Goto
	for _, s := range cmd.Send {
		sw, err := toCk(s.Update)
		if err != nil {
			return nil, err
		}
		res.Send = append(res.Send, checkpoint.Task{Node: s.Node, Writes: sw})
	}
	return res, nil
}

// commit applies cp's task results in task order and stores the next
// checkpoint.
func (r *Runnable) commit(ctx context.Context, cp *frame, v *view) (*frame, error) {
	var groups [][]checkpoint.Write
	var ran []ranTask
	var held []checkpoint.Task // deferred tasks carried to the next step
	for _, t := range cp.Next {
		if t.Deferred {
			held = append(held, t)
			continue
		}
		res := v.results[t.ID]
		groups = append(groups, res.Writes)
		ran = append(ran, ranTask{node: t.Node, res: res})
		v.ran = append(v.ran, t.Node)
	}
	vs, err := r.apply(cp.vals, groups)
	if err != nil {
		return nil, err
	}
	next, err := r.schedule(cp.Step+1, ran, State{values: vs})
	if err != nil {
		return nil, err
	}
	if slices.ContainsFunc(ran, func(t ranTask) bool { return t.res.Parent != nil }) {
		next, held = nil, nil // handed to the parent graph: the subgraph ends
	}
	if len(held) > 0 {
		for _, h := range held {
			// a plain trigger of a node already scheduled again joins it
			if len(h.Writes) == 0 && slices.ContainsFunc(next, func(t checkpoint.Task) bool { return t.Node == h.Node && len(t.Writes) == 0 }) {
				continue
			}
			next = append(next, checkpoint.Task{Node: h.Node, Writes: h.Writes})
		}
		next = r.finishTasks(cp.Step+1, next)
	}
	n := &frame{Checkpoint: &checkpoint.Checkpoint{ThreadID: cp.ThreadID, ID: id.New("ckpt"), ParentID: cp.ID, Step: cp.Step + 1, Source: checkpoint.SourceLoop, Next: next, CreatedAt: time.Now().UTC()}, vals: vs}
	if ps := v.step; ps != nil {
		v.step = nil
		if err := r.putCheckpointWith(context.WithoutCancel(ctx), n, cp, ps); err != nil {
			return nil, err
		}
		for _, fn := range ps.after {
			fn()
		}
		return n, nil
	}
	return n, r.putCheckpoint(ctx, n, cp)
}
