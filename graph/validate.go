package graph

import (
	"encoding/json"
	"fmt"
	"strings"
)

// Registry supplies the names a graph may reference. Agents and Tools
// are name sets resolved against runtime registries; "general" is
// always a valid agent. Graphs holds named graphs for subgraph and
// parallel branch references; Funcs holds registered compute functions.
type Registry struct {
	Graphs map[string]Graph
	Funcs  map[string]Func
	Agents map[string]bool
	Tools  map[string]bool
	// Models names the registered models; nil skips the check of
	// Node.Model.
	Models map[string]bool
}

// Validate checks the definition statically: unknown targets,
// undeclared template/edge keys, unbounded loops, parallel write
// conflicts, unregistered references and recursive subgraphs.
func Validate(g Graph, r Registry) error {
	return g.validate(r, map[string]bool{g.Name: true})
}

func (g Graph) validate(r Registry, stack map[string]bool) error {
	if g.Name == "" {
		return fmt.Errorf("graph: name required")
	}
	if _, ok := g.Nodes[g.Start]; !ok {
		return fmt.Errorf("graph: start node %q not defined", g.Start)
	}
	if g.Output == "" {
		return fmt.Errorf("graph: output key required")
	}
	if !g.declared(g.Output) {
		return fmt.Errorf("graph: output key %q not declared in state", g.Output)
	}
	for key, f := range g.State {
		switch f.Reducer {
		case "", ReducerLast, ReducerAppend, ReducerMerge, ReducerSum:
		default:
			return fmt.Errorf("graph: state key %q has unknown reducer %q", key, f.Reducer)
		}
	}
	for key := range g.InitState {
		if !g.declared(key) {
			return fmt.Errorf("graph: init_state key %q not declared in state", key)
		}
	}
	if d := g.Defaults; d != nil {
		if err := g.validatePolicy("graph defaults", d.Retry, d.Timeout, d.OnError); err != nil {
			return err
		}
	}
	for _, name := range sortedNodes(g.Nodes) {
		if err := g.validateNode(name, r, stack); err != nil {
			return err
		}
	}
	return g.validateLoops()
}

// declared reports whether a (possibly dotted) key root is a state key.
func (g Graph) declared(key string) bool {
	root := key
	if i := strings.IndexByte(key, '.'); i >= 0 {
		root = key[:i]
	}
	_, ok := g.State[root]
	// "$"-prefixed roots come from the host at run start (runtime
	// ExtGraphState, e.g. trusted identity); a missing one fails the render
	return ok || root == ImplicitInputKey || strings.HasPrefix(root, "$")
}

func (g Graph) checkKeys(ctx string, keys []string) error {
	for _, k := range keys {
		if !g.declared(k) {
			return fmt.Errorf("%s: key %q not declared in state", ctx, k)
		}
	}
	return nil
}

func (g Graph) validateNode(name string, r Registry, stack map[string]bool) error {
	n, ok := g.Nodes[name]
	if !ok {
		return fmt.Errorf("node %q not defined", name)
	}
	ctx := "node " + name
	if n.Model != "" {
		if n.Kind != KindModel {
			return fmt.Errorf("%s: model only applies to model nodes", ctx)
		}
		if r.Models != nil && !r.Models[n.Model] {
			return fmt.Errorf("%s: unknown model %q", ctx, n.Model)
		}
	}
	if err := g.validateKind(ctx, n, r, stack); err != nil {
		return err
	}
	if n.Out != "" && !g.declared(n.Out) {
		return fmt.Errorf("%s: out key %q not declared in state", ctx, n.Out)
	}
	if (n.Retry != nil || n.Timeout != "") && !n.Kind.Retryable() {
		return fmt.Errorf("%s: retry and timeout apply to model, tool, compute and agent nodes", ctx)
	}
	if n.OnError != nil && n.Kind == KindInterrupt {
		return fmt.Errorf("%s: interrupt nodes cannot fail (no on_error)", ctx)
	}
	if err := g.validatePolicy(ctx, n.Retry, n.Timeout, n.OnError); err != nil {
		return err
	}
	if err := validateCache(ctx, n); err != nil {
		return err
	}
	return g.validateEdges(ctx, n)
}

// validateKind checks the fields of n's kind (nested graphs recursively).
func (g Graph) validateKind(ctx string, n Node, r Registry, stack map[string]bool) error {
	switch n.Kind {
	case KindAgent:
		if n.Agent != "" && n.Agent != "general" && !r.Agents[n.Agent] {
			return fmt.Errorf("%s: unknown agent %q", ctx, n.Agent)
		}
		if n.Prompt == "" {
			return fmt.Errorf("%s: prompt required", ctx)
		}
		if err := g.checkKeys(ctx, TemplateKeys(n.Prompt)); err != nil {
			return err
		}
	case KindModel:
		if n.Prompt == "" {
			return fmt.Errorf("%s: prompt required", ctx)
		}
		if err := g.checkKeys(ctx, TemplateKeys(n.Prompt)); err != nil {
			return err
		}
		if len(n.Schema) > 0 {
			var v any
			if json.Unmarshal(n.Schema, &v) != nil {
				return fmt.Errorf("%s: schema is not valid JSON", ctx)
			}
		}
	case KindTool:
		if n.Tool == "" || !r.Tools[n.Tool] {
			return fmt.Errorf("%s: unknown tool %q", ctx, n.Tool)
		}
		if len(n.Input) == 0 {
			return fmt.Errorf("%s: input required", ctx)
		}
		var v any
		if err := json.Unmarshal(n.Input, &v); err != nil {
			return fmt.Errorf("%s: input is not valid JSON", ctx)
		}
		if err := g.checkKeys(ctx, TemplateKeysJSON(n.Input)); err != nil {
			return err
		}
	case KindCompute:
		if n.Func == "" {
			return fmt.Errorf("%s: func required", ctx)
		}
		if _, ok := r.Funcs[n.Func]; !ok {
			return fmt.Errorf("%s: unregistered func %q", ctx, n.Func)
		}
	case KindInterrupt:
		// only Out matters: the provided value lands there
	case KindParallel:
		if len(n.Branches) == 0 || len(n.Branches) > 4 {
			return fmt.Errorf("%s: parallel needs 1-4 branches (got %d)",
				ctx, len(n.Branches))
		}
		targets := map[string]int{}
		for _, br := range n.Branches {
			bg, ok := r.Graphs[br]
			if !ok {
				return fmt.Errorf("%s: unknown branch graph %q", ctx, br)
			}
			if stack[bg.Name] {
				return fmt.Errorf("%s: recursive subgraph %q", ctx, bg.Name)
			}
			// A branch writes its Output value into the parent state
			// key of the same name.
			if !g.declared(bg.Output) {
				return fmt.Errorf("%s: branch %q output key %q not declared in parent state",
					ctx, br, bg.Output)
			}
			targets[bg.Output]++
			if err := bg.validate(r, clone(stack, bg.Name)); err != nil {
				return err
			}
		}
		for key, count := range targets {
			if count > 1 {
				r := g.State[key].Reducer
				if r == "" || r == ReducerLast {
					return fmt.Errorf("%s: %d branches write state key %q with reducer %q (non-last required)",
						ctx, count, key, ReducerLast)
				}
			}
		}
	case KindSubgraph:
		sg, ok := r.Graphs[n.Graph]
		if !ok {
			return fmt.Errorf("%s: unknown subgraph %q", ctx, n.Graph)
		}
		if stack[sg.Name] {
			return fmt.Errorf("%s: recursive subgraph %q", ctx, sg.Name)
		}
		for pk, ck := range n.InMap {
			if !g.declared(pk) {
				return fmt.Errorf("%s: in_map key %q not declared in state", ctx, pk)
			}
			if !sg.declared(ck) {
				return fmt.Errorf("%s: in_map target %q not declared in subgraph %q",
					ctx, ck, sg.Name)
			}
		}
		for ck, pk := range n.OutMap {
			if !sg.declared(ck) {
				return fmt.Errorf("%s: out_map key %q not declared in subgraph %q",
					ctx, ck, sg.Name)
			}
			if !g.declared(pk) {
				return fmt.Errorf("%s: out_map target %q not declared in state", ctx, pk)
			}
		}
		if err := sg.validate(r, clone(stack, sg.Name)); err != nil {
			return err
		}
	case KindMap:
		if n.Items == "" || !g.declared(n.Items) {
			return fmt.Errorf("%s: items key %q not declared in state", ctx, n.Items)
		}
		cg, ok := r.Graphs[n.Graph]
		if !ok {
			return fmt.Errorf("%s: unknown map graph %q", ctx, n.Graph)
		}
		if stack[cg.Name] {
			return fmt.Errorf("%s: recursive subgraph %q", ctx, cg.Name)
		}
		if n.Concurrency < 0 || n.Concurrency > MaxMapConcurrency {
			return fmt.Errorf("%s: concurrency must be 1-%d", ctx, MaxMapConcurrency)
		}
		if n.MaxItems < 0 || n.MaxItems > MaxMapItems {
			return fmt.Errorf("%s: max_items must be 1-%d", ctx, MaxMapItems)
		}
		if k := n.ItemKeyOrDefault(); !cg.declared(k) {
			return fmt.Errorf("%s: item key %q not declared in graph %q", ctx, k, cg.Name)
		}
		if n.IndexKey != "" && !cg.declared(n.IndexKey) {
			return fmt.Errorf("%s: index key %q not declared in graph %q", ctx, n.IndexKey, cg.Name)
		}
		if n.Out == "" {
			return fmt.Errorf("%s: out required", ctx)
		}
		if err := cg.validate(r, clone(stack, cg.Name)); err != nil {
			return err
		}
	default:
		return fmt.Errorf("%s: unknown kind %q", ctx, n.Kind)
	}
	return nil
}

// validateEdges checks n's outgoing edges and their conditions.
func (g Graph) validateEdges(ctx string, n Node) error {
	for i, e := range n.Next {
		if e.To != END {
			if _, ok := g.Nodes[e.To]; !ok {
				return fmt.Errorf("%s: edge %d targets unknown node %q", ctx, i, e.To)
			}
		}
		if e.When != nil {
			switch e.When.Op {
			case "eq", "ne", "contains", "not_contains", "starts_with", "ends_with", "gt", "gte", "lt", "lte":
				if len(e.When.Value) == 0 {
					return fmt.Errorf("%s: edge %d op %q requires value", ctx, i, e.When.Op)
				}
				var operand any
				if err := json.Unmarshal(e.When.Value, &operand); err != nil {
					return fmt.Errorf("%s: edge %d value is not valid JSON", ctx, i)
				}
				switch e.When.Op {
				case "starts_with", "ends_with":
					if _, ok := operand.(string); !ok {
						return fmt.Errorf("%s: edge %d op %q needs a string value", ctx, i, e.When.Op)
					}
				case "gt", "gte", "lt", "lte":
					if _, ok := operand.(float64); !ok {
						return fmt.Errorf("%s: edge %d op %q needs a number value", ctx, i, e.When.Op)
					}
				}
			case "exists", "truthy", "falsy", "empty", "not_empty":
			default:
				return fmt.Errorf("%s: edge %d has unknown op %q", ctx, i, e.When.Op)
			}
			if err := g.checkKeys(ctx, []string{e.When.Key}); err != nil {
				return err
			}
		}
	}
	return nil
}

// validateLoops requires every edge cycle to contain at least one node
// with MaxVisits > 1 (MaxVisits is the execution bound, so only a bound
// above 1 permits a revisit). Equivalently, the subgraph induced by
// unbounded nodes must be acyclic.
func (g Graph) validateLoops() error {
	unbounded := func(name string) bool { return g.Nodes[name].MaxVisits <= 1 }
	const (
		white = iota // unvisited
		gray         // on the DFS stack
		black        // done
	)
	color := map[string]int{}
	var dfs func(n string) error
	dfs = func(n string) error {
		color[n] = gray
		next := g.Nodes[n].Next
		if r := g.Effective(n, g.Nodes[n]).OnError; r != nil {
			next = append(append([]Edge(nil), next...), Edge{To: r.To})
		}
		for _, e := range next {
			if e.To == END {
				continue
			}
			if !unbounded(e.To) {
				continue
			}
			switch color[e.To] {
			case gray:
				return fmt.Errorf(
					"loop through %q has no node with max_visits > 1", e.To)
			case white:
				if err := dfs(e.To); err != nil {
					return err
				}
			}
		}
		color[n] = black
		return nil
	}
	for _, name := range sortedNodes(g.Nodes) {
		if unbounded(name) && color[name] == white {
			if err := dfs(name); err != nil {
				return err
			}
		}
	}
	return nil
}

func clone(set map[string]bool, add string) map[string]bool {
	out := make(map[string]bool, len(set)+1)
	for k := range set {
		out[k] = true
	}
	out[add] = true
	return out
}
