package runtime

import (
	"context"
	"encoding/json"
	"strings"
	"sync"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// transactRetry re-runs a retry-safe worker transaction when a version
// CAS loses to a concurrent run mutation (Cancel/Decide/ProvideInput or
// a sibling branch). Same pattern as Engine.Cancel: up to 5 attempts,
// the callback rolled back cleanly each time. `reset` clears the
// closure outputs before each attempt.
func (e *Engine) transactRetry(ctx context.Context, reset func(), fn func(tx store.Tx) error) error {
	var err error
	for i := 0; i < 5; i++ {
		reset()
		err = e.transact(ctx, fn)
		if schema.CodeOf(err) != schema.CodeStateConflict {
			return err
		}
	}
	return err
}

// graphInputText renders the run's first user input as the `input`
// state value (JSON string).
func (e *Engine) graphInputText(ctx context.Context, tx store.Tx, scope, runID string) (json.RawMessage, error) {
	msgs, err := e.msgs(tx).List(ctx, scope, runID)
	if err != nil {
		return nil, err
	}
	var b strings.Builder
	for _, m := range msgs {
		if m.Message.Role != schema.RoleUser {
			continue
		}
		for _, blk := range m.Message.Content {
			if blk.Type != schema.BlockText {
				continue
			}
			// Engine-injected context is not user input.
			if strings.HasPrefix(blk.Text, "<project_instructions") ||
				strings.HasPrefix(blk.Text, "<memories>") {
				continue
			}
			if b.Len() > 0 {
				b.WriteByte('\n')
			}
			b.WriteString(blk.Text)
		}
		break // only the first user message seeds `input`
	}
	return json.Marshal(b.String())
}

// graphResult renders state[Output]: strings verbatim, other values as JSON.
func graphResult(g graph.Graph, state map[string]json.RawMessage) string {
	v, ok := state[g.Output]
	if !ok {
		return ""
	}
	var s string
	if json.Unmarshal(v, &s) == nil {
		return s
	}
	return string(v)
}

// graphRegistry resolves names a graph may reference.
func (e *Engine) graphRegistry() graph.Registry {
	tools := map[string]bool{}
	for _, d := range e.tools.Defs() {
		tools[d.Name] = true
	}
	agents := map[string]bool{"general": true}
	for n := range e.cfg.SubAgents {
		agents[n] = true
	}
	graphs := map[string]graph.Graph{}
	for k, g := range e.cfg.Graphs {
		graphs[k] = g
		graphs[g.Name] = g
	}
	models := map[string]bool{}
	for _, name := range e.ModelNames() {
		models[name] = true
	}
	return graph.Registry{Graphs: graphs, Funcs: e.cfg.Funcs,
		Agents: agents, Tools: tools, Models: models}
}

// HasGraph reports whether a workflow graph is registered under name.
func (e *Engine) HasGraph(name string) bool {
	_, err := e.graphByName(name)
	return err == nil
}

func (e *Engine) graphByName(name string) (graph.Graph, error) {
	if g, ok := e.cfg.Graphs[name]; ok {
		return g, nil
	}
	for _, g := range e.cfg.Graphs {
		if g.Name == name {
			return g, nil
		}
	}
	if e.cfg.GraphSource != nil {
		if g, ok := e.cfg.GraphSource(name); ok {
			return g, nil
		}
	}
	return graph.Graph{}, schema.Errorf(schema.CodeInvalidInput,
		"unknown graph %q", name)
}

// ValidateGraph statically validates g against the engine's registered
// tools, compute functions and configured graphs. extraAgents are
// additional agent names agent nodes may reference (e.g. published
// platform agents). Parallel/subgraph targets must already be known to
// the engine; use ValidateGraphSet for graphs that bring their own.
func (e *Engine) ValidateGraph(g graph.Graph, extraAgents []string) error {
	return e.ValidateGraphSet(g, nil, extraAgents)
}

// ValidateGraphSet is ValidateGraph with sibling graphs (parallel
// branches, subgraphs) supplied by name.
func (e *Engine) ValidateGraphSet(g graph.Graph, siblings map[string]graph.Graph, extraAgents []string) error {
	reg := e.graphRegistry()
	for _, a := range extraAgents {
		reg.Agents[a] = true
	}
	for name, sg := range siblings {
		reg.Graphs[name] = sg
		reg.Graphs[sg.Name] = sg
	}
	return graph.Validate(g, reg)
}

// nodeOutcome is what execGraphNode produces outside transactions.
type nodeOutcome struct {
	out  json.RawMessage
	park string // wait reason: parked, not committed
	err  *store.ErrorInfo
	// usage and model fill the manifest for model nodes.
	usage *schema.Usage
	model string
}

func copyState(in map[string]json.RawMessage) map[string]json.RawMessage {
	out := make(map[string]json.RawMessage, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func errInfo(code schema.Code, msg string) *store.ErrorInfo {
	return &store.ErrorInfo{Code: code, Message: msg}
}

// --- commit -----------------------------------------------------------------

// graphEventTx appends a graph event inside tx.
func (e *Engine) graphEventTx(tx store.Tx, run store.RunRecord, typ string, d graphNodeData) {
	e.appendEventTx(tx, &schema.Event{
		Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID,
		Type: typ, Data: eventData(d),
	})
}

// execLeafNode runs one non-composite node (at the root or inside a
// parallel branch, subgraph or map item: kernelgraph runs those as nested
// threads) against its state.
func (e *Engine) execLeafNode(ctx context.Context, scope, runID string, run store.RunRecord, g graph.Graph, n graph.Node, state map[string]json.RawMessage, step *store.GraphStepRecord) nodeOutcome {
	switch n.Kind {
	case graph.KindCompute:
		fn := e.cfg.Funcs[n.Func]
		if fn == nil {
			return nodeOutcome{err: errInfo(schema.CodeInternal,
				"unregistered compute func "+n.Func)}
		}
		// a func that ignores ctx still yields to a node timeout
		type res struct {
			out json.RawMessage
			err error
		}
		done := make(chan res, 1)
		st := copyState(state)
		go func() {
			out, err := fn(ctx, st)
			done <- res{out, err}
		}()
		var r res
		select {
		case r = <-done:
		case <-ctx.Done():
			r.err = ctx.Err()
		}
		if r.err != nil {
			return nodeOutcome{err: errInfo(schema.CodeInternal, r.err.Error())}
		}
		return nodeOutcome{out: r.out}
	case graph.KindInterrupt:
		return e.parkInterrupt(scope, runID, run, n, state, step)
	case graph.KindTool:
		return e.nestedToolCall(ctx, scope, runID, run, n, state, step)
	case graph.KindAgent:
		return e.execGraphAgentAt(ctx, scope, runID, run, g, n, state, step)
	case graph.KindModel:
		return e.execGraphModelAt(ctx, scope, runID, run, g, n, state, step)
	}
	return nodeOutcome{err: errInfo(schema.CodeInternal,
		"unknown graph node kind "+string(n.Kind))}
}

// graphSeqMu serializes step inserts (parallel branches allocate step
// seqs concurrently).
var graphSeqMu sync.Mutex

// ExtGraphState is the definition extension carrying host-provided
// state for a graph run (a JSON object). Only "$"-prefixed keys are taken
// (e.g. the platform's trusted {{$user.*}}), so a host value can never
// shadow a key the graph itself writes or seeds.
const ExtGraphState = "threads3.graph_state"

// initialGraphState is the state a graph run starts with: the input text,
// the graph's InitState values and the definition's host state.
func initialGraphState(g graph.Graph, input json.RawMessage, def agent.Definition) map[string]json.RawMessage {
	st := map[string]json.RawMessage{graph.ImplicitInputKey: input}
	for k, v := range g.InitState {
		st[k] = v
	}
	var host map[string]json.RawMessage
	if raw, ok := def.Extensions[ExtGraphState]; ok && json.Unmarshal(raw, &host) == nil {
		for k, v := range host {
			if strings.HasPrefix(k, "$") {
				st[k] = v
			}
		}
	}
	return st
}

// graphStateSnapshotMax caps a step's stored state snapshot.
const graphStateSnapshotMax = 256 << 10

// graphStateSnapshot marshals the post-commit state for the step record;
// nil when the state is empty or over the cap.
func graphStateSnapshot(state map[string]json.RawMessage) json.RawMessage {
	if len(state) == 0 {
		return nil
	}
	b, err := json.Marshal(state)
	if err != nil || len(b) > graphStateSnapshotMax {
		return nil
	}
	return b
}
