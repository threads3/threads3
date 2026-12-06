package flow

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/log"
)

// Input is the workflow input of a new thread. A durable thread executes
// one workflow instance; later Invoke calls continue that instance, so
// input is recorded once rather than restarting the graph.
type Input struct{ writes []Write }

// Values is input from explicit channel writes.
func Values(ws ...Write) *Input { return &Input{writes: slices.Clone(ws)} }

// Runnable is a compiled state graph.
type Runnable[S any] struct {
	g           *StateGraph[S]
	limit       int
	concurrency int
}

// Input is new input from a partial S.
func (r *Runnable[S]) Input(s S) *Input { return Values(r.g.sc.writes(s)...) }

// Invoke runs or continues thread on st. Pass input only when starting a
// thread; a paused thread is continued with nil input after Resume.
func (r *Runnable[S]) Invoke(ctx context.Context, st log.Store, thread string, in *Input, opts ...durable.RunOption) (durable.Result[S], error) {
	if st == nil {
		var zero durable.Result[S]
		return zero, errors.New("flow: nil log store")
	}
	if r.concurrency > 0 {
		opts = append([]durable.RunOption{durable.WithMaxConcurrency(r.concurrency)}, opts...)
	}
	return durable.Run(ctx, st, thread, func(c durable.Ctx) (S, error) {
		return r.execute(c, in)
	}, opts...)
}

// Run invokes the thread and returns its final state. Pending is non-empty
// when the workflow is waiting for an external answer or reconciliation.
func (r *Runnable[S]) Run(ctx context.Context, st log.Store, thread string, in *Input, opts ...durable.RunOption) (S, []durable.Pending, error) {
	res, err := r.Invoke(ctx, st, thread, in, opts...)
	if err != nil {
		var zero S
		return zero, nil, err
	}
	return res.Out, res.Pending, nil
}

// Resume answers one flow interrupt on thread.
func Resume(ctx context.Context, st log.Store, thread, key string, answer any) error {
	return durable.Resume(ctx, st, thread, map[string]any{key: answer})
}

type inputOutcome struct {
	Writes  []Write                    `json:"writes"`
	Values  map[string]json.RawMessage `json:"values"`
	Seeded  bool                       `json:"seeded,omitempty"`
	Pending []taskSpec                 `json:"pending,omitempty"`
}

type taskSpec struct {
	Node    string  `json:"node"`
	Overlay []Write `json:"overlay,omitempty"`
}

var errFlowNodePaused = errors.New("flow: node paused")

type taskOutcome struct {
	Node   string   `json:"node"`
	Update []Write  `json:"update,omitempty"`
	Goto   []string `json:"goto,omitempty"`
	Send   []Send   `json:"send,omitempty"`
}

func normalizeWrites(ws []Write) ([]Write, error) {
	out := make([]Write, len(ws))
	for i, w := range ws {
		if w.err != nil {
			return nil, fmt.Errorf("flow: write channel %q: %w", w.Channel, w.err)
		}
		if w.Channel == "" {
			return nil, errors.New("flow: write with empty channel")
		}
		var compact bytes.Buffer
		if err := json.Compact(&compact, w.Value); err != nil {
			return nil, fmt.Errorf("flow: write channel %q: invalid JSON: %w", w.Channel, err)
		}
		out[i] = Write{Channel: w.Channel, Value: append(json.RawMessage(nil), compact.Bytes()...)}
	}
	return out, nil
}

func sameWrites(a, b []Write) bool {
	aj, aerr := json.Marshal(a)
	bj, berr := json.Marshal(b)
	return aerr == nil && berr == nil && bytes.Equal(aj, bj)
}

func (r *Runnable[S]) seed(c durable.Ctx, in *Input) (inputOutcome, error) {
	var writes []Write
	if in != nil {
		writes = slices.Clone(in.writes)
	}
	writes, err := normalizeWrites(writes)
	if err != nil {
		return inputOutcome{}, err
	}
	return durable.Step(c, "input", func(context.Context) (inputOutcome, error) {
		values := map[string]json.RawMessage{}
		if err := r.applyWrites(values, writes); err != nil {
			return inputOutcome{}, durable.System(err)
		}
		if _, err := r.g.sc.decode(values); err != nil {
			return inputOutcome{}, durable.System(err)
		}
		return inputOutcome{Writes: writes, Values: values}, nil
	})
}

func (r *Runnable[S]) execute(c durable.Ctx, in *Input) (S, error) {
	var zero S
	seed, err := r.seed(c, in)
	if err != nil {
		return zero, err
	}
	if in != nil && len(in.writes) != 0 {
		writes, werr := normalizeWrites(in.writes)
		if werr != nil {
			return zero, werr
		}
		if !sameWrites(writes, seed.Writes) {
			return zero, fmt.Errorf("%w on thread input", ErrInputConflict)
		}
	}
	values := cloneValues(seed.Values)
	var active []taskSpec
	if seed.Seeded {
		for name := range seed.Values {
			if r.g.sc.byName[name].name == "" {
				return zero, fmt.Errorf("%w: migrated state uses unknown channel %q", ErrInvalidUpdate, name)
			}
		}
		active = slices.Clone(seed.Pending)
		for _, task := range active {
			if r.g.nodes[task.Node] == nil {
				return zero, fmt.Errorf("%w: migrated pending task uses unknown node %q", ErrInvalidGraph, task.Node)
			}
		}
	} else {
		active, err = r.initialTasks(values)
		if err != nil {
			return zero, err
		}
	}
	for superstep := 1; len(active) != 0; superstep++ {
		if superstep > r.limit {
			return zero, fmt.Errorf("%w (%d)", ErrRecursionLimit, r.limit)
		}
		futs := make([]durable.Future[taskOutcome], len(active))
		seen := map[string]int{}
		for i, task := range active {
			task := task
			baseKey := taskOperationKey(superstep, task)
			occurrence := seen[baseKey]
			seen[baseKey]++
			name := fmt.Sprintf("%s-%d", baseKey, occurrence)
			futs[i] = durable.Go(c, name, func(gc durable.Ctx) (taskOutcome, error) {
				return r.runTask(gc, task, values)
			})
		}
		outcomes := make([]taskOutcome, len(active))
		for i := range futs {
			outcomes[i], err = futs[i].Wait()
			if err != nil {
				return zero, err
			}
		}
		var writes []Write
		for _, out := range outcomes {
			writes = append(writes, out.Update...)
		}
		if err := r.applyWrites(values, writes); err != nil {
			return zero, err
		}
		active, err = r.nextTasks(values, outcomes)
		if err != nil {
			return zero, err
		}
	}
	return r.g.sc.decode(values)
}

// taskOperationKey binds a durable Go scope to the logical task, not only
// to its ordinal position. Otherwise reordering or resizing a dynamic
// fan-out could replay one node's recorded outcome as another node's.
func taskOperationKey(superstep int, task taskSpec) string {
	h := sha256.New()
	h.Write([]byte{byte(superstep), byte(superstep >> 8), byte(superstep >> 16), byte(superstep >> 24)})
	h.Write([]byte(task.Node))
	h.Write([]byte{0})
	for _, w := range task.Overlay {
		h.Write([]byte(w.Channel))
		h.Write([]byte{0})
		h.Write(w.Value)
		h.Write([]byte{0xff})
	}
	return "task-s" + fmt.Sprint(superstep) + "-" + hex.EncodeToString(h.Sum(nil)[:12])
}

func (r *Runnable[S]) runTask(c durable.Ctx, task taskSpec, base map[string]json.RawMessage) (taskOutcome, error) {
	node := r.g.nodes[task.Node]
	if node == nil {
		return taskOutcome{}, fmt.Errorf("flow: unknown node %q", task.Node)
	}
	return durable.Step(c, "run", func(ctx context.Context) (taskOutcome, error) {
		view, err := r.overlay(base, task.Overlay)
		if err != nil {
			return taskOutcome{}, err
		}
		s, err := r.g.sc.decode(view)
		if err != nil {
			return taskOutcome{}, err
		}
		nodeCtx, nodeInfo := durable.CallbackStart(ctx, durable.KindFlowNode, task.Node, "", s, nil)
		var cmd *Command
		func() {
			defer func() {
				if p := recover(); p != nil {
					var perr error
					if durable.IsPause(p) {
						perr = errFlowNodePaused
					} else if err, ok := p.(error); ok {
						perr = err
					} else {
						perr = &durable.PanicError{Value: p}
					}
					durable.CallbackError(nodeCtx, nodeInfo, perr)
					panic(p)
				}
			}()
			cmd, err = node.fn(nodeCtx, s)
		}()
		if err != nil {
			durable.CallbackError(nodeCtx, nodeInfo, err)
			return taskOutcome{}, err
		}
		durable.CallbackEnd(nodeCtx, nodeInfo, cmd)
		if cmd == nil {
			return taskOutcome{Node: task.Node}, nil
		}
		out := taskOutcome{Node: task.Node, Goto: slices.Clone(cmd.Goto), Send: slices.Clone(cmd.Send)}
		update, err := normalizeWrites(cmd.Update)
		if err != nil {
			return taskOutcome{}, err
		}
		out.Update = update
		for i := range out.Send {
			update, err := normalizeWrites(out.Send[i].Update)
			if err != nil {
				return taskOutcome{}, err
			}
			out.Send[i].Update = update
		}
		return out, nil
	}, durable.Retry(node.opts.retry))
}

func (r *Runnable[S]) overlay(base map[string]json.RawMessage, overlay []Write) (map[string]json.RawMessage, error) {
	out := cloneValues(base)
	ws, err := normalizeWrites(overlay)
	if err != nil {
		return nil, err
	}
	for _, w := range ws {
		if r.g.sc.byName[w.Channel].name == "" {
			return nil, fmt.Errorf("%w: unknown channel %q", ErrInvalidUpdate, w.Channel)
		}
		out[w.Channel] = cloneRaw(w.Value)
	}
	return out, nil
}

func (r *Runnable[S]) applyWrites(values map[string]json.RawMessage, writes []Write) error {
	ws, err := normalizeWrites(writes)
	if err != nil {
		return err
	}
	written := map[string]bool{}
	for _, w := range ws {
		fd, ok := r.g.sc.byName[w.Channel]
		if !ok {
			return fmt.Errorf("%w: unknown channel %q", ErrInvalidUpdate, w.Channel)
		}
		if fd.mode == "" {
			if written[w.Channel] {
				return fmt.Errorf("%w: channel %q written twice in one superstep", ErrInvalidUpdate, w.Channel)
			}
			values[w.Channel] = cloneRaw(w.Value)
		} else {
			folded, err := fd.reduce(values[w.Channel], w.Value)
			if err != nil {
				return err
			}
			values[w.Channel] = folded
		}
		written[w.Channel] = true
	}
	return nil
}

func (r *Runnable[S]) initialTasks(values map[string]json.RawMessage) ([]taskSpec, error) {
	s, err := r.g.sc.decode(values)
	if err != nil {
		return nil, err
	}
	return r.schedule(s, START)
}

func (r *Runnable[S]) nextTasks(values map[string]json.RawMessage, outcomes []taskOutcome) ([]taskSpec, error) {
	s, err := r.g.sc.decode(values)
	if err != nil {
		return nil, err
	}
	plain := map[string]bool{}
	var out []taskSpec
	addPlain := func(node string) error {
		if node == END {
			return nil
		}
		if r.g.nodes[node] == nil {
			return fmt.Errorf("%w: route to unknown node %q", ErrInvalidGraph, node)
		}
		if !plain[node] {
			plain[node] = true
			out = append(out, taskSpec{Node: node})
		}
		return nil
	}
	addSend := func(send Send) error {
		if r.g.nodes[send.Node] == nil {
			return fmt.Errorf("%w: send to unknown node %q", ErrInvalidGraph, send.Node)
		}
		out = append(out, taskSpec{Node: send.Node, Overlay: send.Update})
		return nil
	}
	for _, outcome := range outcomes {
		if len(outcome.Goto) != 0 || len(outcome.Send) != 0 {
			for _, node := range outcome.Goto {
				if err := addPlain(node); err != nil {
					return nil, err
				}
			}
			for _, send := range outcome.Send {
				if err := addSend(send); err != nil {
					return nil, err
				}
			}
			continue
		}
		if err := r.scheduleWith(s, outcome.Node, addPlain, addSend); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (r *Runnable[S]) schedule(s S, from string) ([]taskSpec, error) {
	plain := map[string]bool{}
	var out []taskSpec
	addPlain := func(node string) error {
		if node == END {
			return nil
		}
		if r.g.nodes[node] == nil {
			return fmt.Errorf("%w: route to unknown node %q", ErrInvalidGraph, node)
		}
		if !plain[node] {
			plain[node] = true
			out = append(out, taskSpec{Node: node})
		}
		return nil
	}
	addSend := func(send Send) error {
		if r.g.nodes[send.Node] == nil {
			return fmt.Errorf("%w: send to unknown node %q", ErrInvalidGraph, send.Node)
		}
		out = append(out, taskSpec{Node: send.Node, Overlay: send.Update})
		return nil
	}
	return out, r.scheduleWith(s, from, addPlain, addSend)
}

func (r *Runnable[S]) scheduleWith(s S, from string, addPlain func(string) error, addSend func(Send) error) error {
	for _, to := range r.g.edges[from] {
		if err := addPlain(to); err != nil {
			return err
		}
	}
	for _, b := range r.g.branches[from] {
		if b.route != nil {
			to := b.route(s)
			if len(b.targets) != 0 && !slices.Contains(b.targets, to) {
				return fmt.Errorf("%w: route from %q returned %q outside declared targets", ErrInvalidGraph, from, to)
			}
			if err := addPlain(to); err != nil {
				return err
			}
		}
		if b.send != nil {
			for _, send := range b.send(s) {
				if len(b.targets) != 0 && !slices.Contains(b.targets, send.Node) {
					return fmt.Errorf("%w: send from %q returned %q outside declared targets", ErrInvalidGraph, from, send.Node)
				}
				if err := addSend(send); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
