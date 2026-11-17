package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/threads3/framework/kernel/checkpoint"
)

type subgraphSpec struct {
	graph *Graph
	opts  []CompileOption
	io    *SubgraphMapping
}

// SubgraphMapping maps state across a subgraph with channels of its own
// (LangGraph's subgraph called from a node with a state transform), so
// the subgraph stays a checkpointed, interruptible node.
type SubgraphMapping struct {
	// In builds the subgraph's input from the parent state (writes to the
	// subgraph's channels).
	In func(parent State) []Write
	// Out maps the subgraph's final state to the parent's writes (nil =
	// none); a Command.ToParent handoff's writes and Goto follow it.
	Out func(sub State) []Write
}

// AddSubgraphMapped adds a subgraph whose state is mapped by m instead of
// shared by channel name (see AddSubgraph for threads, interrupts,
// streaming and handoffs).
func (g *Graph) AddSubgraphMapped(name string, sub *Graph, m SubgraphMapping, opts ...CompileOption) *Graph {
	if m.In == nil {
		g.fail(fmt.Errorf("kernel: subgraph %q mapping has no In", name))
		return g
	}
	g.AddSubgraph(name, sub, opts...)
	if n := g.nodes[name]; n != nil && n.sub != nil {
		n.sub.io = &m
	}
	return g
}

// AddSubgraph adds a graph as a node (LangGraph's add_node(name,
// subgraph)). The subgraph is compiled with this graph's checkpointer
// (opts may override it) and runs in its own thread, namespaced under the
// parent task ("<thread>|<task>"), so it is checkpointed, recovered and
// time-travelled like any thread:
//
//   - Input: the parent's values of the channels both graphs declare
//     (only sub's InputChannels when set).
//   - Output: every write the subgraph's tasks made to those channels
//     (only sub's OutputChannels when set), applied to the parent through
//     the parent's reducers (a last-value channel gets the final value),
//     so appended items are not repeated.
//   - Handoff: a subgraph node returning a Command with ToParent ends the
//     subgraph; its Update and Goto become the subgraph node's (LangGraph
//     Command.PARENT — e.g. an agent handing over to a sibling agent).
//   - Interrupts inside the subgraph are the parent's pending interrupts
//     (PendingInterrupt.Namespace names the path); Resume / ResumeEach
//     answer them as usual and the subgraph continues where it paused.
//   - The run-time context and store are the parent invocation's.
//
// For a subgraph over different channels, use AddSubgraphMapped.
func (g *Graph) AddSubgraph(name string, sub *Graph, opts ...CompileOption) *Graph {
	if sub == nil {
		g.fail(fmt.Errorf("kernel: subgraph %q is nil", name))
		return g
	}
	g.AddNode(name, subgraphNode(name))
	if n := g.nodes[name]; n != nil && n.sub == nil {
		n.sub = &subgraphSpec{graph: sub, opts: opts}
	}
	return g
}

func (r *Runnable) compileSubgraphs() error {
	for _, name := range r.g.order {
		spec := r.g.nodes[name].sub
		if spec == nil {
			continue
		}
		opts := append([]CompileOption{WithCheckpointer(r.saver), WithRecursionLimit(r.limit)}, spec.opts...)
		sub, err := spec.graph.Compile(opts...)
		if err != nil {
			return fmt.Errorf("%w: subgraph %q: %v", ErrInvalidGraph, name, err)
		}
		if r.subs == nil {
			r.subs = map[string]*Runnable{}
		}
		r.subs[name] = sub
	}
	return nil
}

func subgraphNode(name string) Node {
	return func(ctx context.Context, s State) (*Command, error) {
		rc, _ := ctx.Value(runCtxKey{}).(*runCtx)
		info, ok := Info(ctx)
		if rc == nil || rc.self == nil || rc.self.subs[name] == nil || !ok {
			return nil, fmt.Errorf("subgraph %q not compiled", name)
		}
		parent, sub := rc.self, rc.self.subs[name]
		io := parent.g.nodes[name].sub.io
		cfg := Config{ThreadID: info.ThreadID + "|" + info.TaskID, Subgraphs: rc.subgraphs, Debug: rc.debug}
		// with Config.Subgraphs the subgraph's events join the parent's
		// stream under this task's namespace
		var forward func(Event) error
		if tc, _ := ctx.Value(taskCtxKey{}).(*taskCtx); rc.subgraphs && tc != nil && tc.emit != nil {
			ns := name + ":" + info.TaskID
			forward = func(ev Event) error { //nolint:unparam // Stream callback signature
				ev.Namespace = append([]string{ns}, ev.Namespace...)
				tc.emit(ev)
				return nil
			}
		}
		sctx := context.WithValue(ctx, asSubgraphKey{}, sub)
		run := func(in *Input) error {
			_, err := sub.Stream(sctx, cfg, in, forward)
			return err
		}
		for {
			snap, err := sub.GetState(ctx, cfg)
			switch {
			case errors.Is(err, ErrNoThread):
				var in []Write
				if io != nil {
					in = io.In(s)
				} else {
					for _, ch := range sub.g.chOrder {
						if v, ok := s.values[ch]; ok && parent.g.channels[ch] != nil && sub.g.takes(ch) {
							in = append(in, Write{Channel: ch, Value: v.bytes()})
						}
					}
				}
				if err := run(Values(in...)); err != nil {
					return nil, err
				}
			case err != nil:
				return nil, err
			case len(snap.Interrupts) > 0:
				// the k-th pause of this node returns the k-th answer on
				// re-runs: answers to pauses already resolved are skipped
				answers, err := interruptNested(ctx, snap.Interrupts)
				if err != nil {
					return nil, err
				}
				fwd := map[string]any{}
				for _, p := range snap.Interrupts {
					if v, ok := answers[p.ID]; ok {
						fwd[p.ID] = v
					}
				}
				if len(fwd) == 0 {
					continue
				}
				if err := run(ResumeEach(fwd)); err != nil {
					return nil, err
				}
			case len(snap.Next) > 0:
				if err := run(nil); err != nil {
					return nil, err
				}
			default:
				ws, pc, err := subgraphWrites(ctx, sub, cfg.ThreadID, parent.g)
				if err != nil {
					return nil, err
				}
				if io != nil {
					ws = nil
					if io.Out != nil {
						ws = io.Out(snap.State)
					}
				}
				cmd := &Command{Update: ws}
				if pc != nil {
					for _, w := range fromCk(pc.Writes) {
						if ch := parent.g.channels[w.Channel]; ch != nil && !ch.reduced() {
							// the handoff's value wins over the subgraph's
							cmd.Update = slices.DeleteFunc(cmd.Update, func(o Write) bool { return o.Channel == w.Channel })
						}
						cmd.Update = append(cmd.Update, w)
					}
					cmd.Goto = pc.Goto
				}
				return cmd, nil
			}
		}
	}
}

// interruptNested pauses the running task with a subgraph's pending
// interrupts; the resume value is {subgraph pause id: answer}.
func interruptNested(ctx context.Context, pending []PendingInterrupt) (map[string]json.RawMessage, error) {
	tc, ok := ctx.Value(taskCtxKey{}).(*taskCtx)
	if !ok {
		return nil, fmt.Errorf("kernel: subgraph interrupt outside a node")
	}
	tc.mu.Lock()
	idx := tc.next
	tc.next++
	tc.mu.Unlock()
	if idx < len(tc.resumes) {
		var out map[string]json.RawMessage
		if err := json.Unmarshal(tc.resumes[idx], &out); err != nil {
			return nil, fmt.Errorf("kernel: subgraph resume value: %w", err)
		}
		return out, nil
	}
	nested := make([]PendingInterrupt, len(pending))
	for i, p := range pending {
		p.parent, p.sub = "", ""
		nested[i] = p
	}
	val, _ := json.Marshal(map[string]any{"subgraph": true, "interrupts": nested})
	return nil, &interruptErr{index: idx, value: val, nested: nested}
}

// subgraphWrites collects the writes the subgraph thread's tasks made to
// channels the parent declares, oldest step first (tasks in their step's
// order); a parent last-value channel keeps only its final write.
// Two reads whatever the thread's length: the stored checkpoints (their
// task lists; values are not rebuilt) and every record of the thread
// (checkpoint.AllRecords: one query on savers with a ThreadRecorder).
//
// pc is the Command.ToParent the subgraph ended with (several in its last
// step: writes joined, gotos merged in task order).
func subgraphWrites(ctx context.Context, sub *Runnable, thread string, parent *Graph) (out []Write, pc *parentCmd, err error) {
	sv := sub.sv(ctx)
	cps, err := sv.List(ctx, thread, 0)
	if err != nil {
		return nil, nil, err
	}
	all, err := checkpoint.AllRecords(ctx, sv, thread)
	if err != nil {
		return nil, nil, err
	}
	for i := len(cps) - 1; i >= 0; i-- {
		cp := cps[i]
		recs := all[cp.ID]
		if len(recs) == 0 {
			continue
		}
		v := viewOf(recs)
		for _, t := range cp.Next {
			res, ok := v.results[t.ID]
			if !ok {
				continue
			}
			if p := res.Parent; p != nil { // only the last step can hold one
				if pc == nil {
					pc = &parentCmd{}
				}
				pc.Writes = append(pc.Writes, p.Writes...)
				for _, g := range p.Goto {
					if !slices.Contains(pc.Goto, g) {
						pc.Goto = append(pc.Goto, g)
					}
				}
			}
			for _, w := range res.Writes {
				ch := parent.channels[w.Channel]
				if ch == nil || !sub.g.gives(w.Channel) {
					continue
				}
				if !ch.reduced() {
					out = slices.DeleteFunc(out, func(o Write) bool { return o.Channel == w.Channel })
				}
				out = append(out, Write{Channel: w.Channel, Value: w.Value})
			}
		}
	}
	return out, pc, nil
}

// asSubgraphKey marks the ctx of a Runnable run by a subgraph node (the
// value is that Runnable): Command.ToParent is allowed there only.
type asSubgraphKey struct{}
