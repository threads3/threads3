// Package graph defines durable workflow graphs: typed state fields
// with reducers, nodes (agent/model/tool/compute/interrupt/parallel/
// subgraph), conditional edges with bounded loops, validation and a
// canonical digest. The runtime executes graphs on the same engine as
// autonomous agent runs — events, approvals, budgets, cancel and
// recovery are shared.
package graph

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"
)

// Reducer merges a node output into a state field.
type Reducer string

const (
	ReducerLast   Reducer = "last"   // replace (default)
	ReducerAppend Reducer = "append" // append to a JSON array
	ReducerMerge  Reducer = "merge"  // shallow object merge
	ReducerSum    Reducer = "sum"    // numeric addition
)

// Kind is a node type.
type Kind string

const (
	KindAgent     Kind = "agent"     // named sub-agent child run
	KindModel     Kind = "model"     // single model call, no tools
	KindTool      Kind = "tool"      // registered tool call
	KindCompute   Kind = "compute"   // deterministic Go function
	KindInterrupt Kind = "interrupt" // wait for human input
	KindParallel  Kind = "parallel"  // concurrent branch subgraphs
	KindSubgraph  Kind = "subgraph"  // another graph, inlined
	KindMap       Kind = "map"       // a graph run once per element of an array
)

// END is the sentinel edge target terminating the run.
const END = "END"

// ImplicitInputKey is the state key seeded with the run's input text;
// it is implicitly declared for templates and edges.
const ImplicitInputKey = "input"

// Graph is a validated workflow definition.
type Graph struct {
	Name, Version string
	// Start is the first node executed.
	Start string
	// Output is the state key returned as the run's result (strings
	// verbatim, other values as JSON).
	Output string
	State  map[string]Field
	Nodes  map[string]Node
	// InitState seeds state keys at the start of a run, after `input`
	// (single-node debugging feeds a node the values it reads this way).
	InitState map[string]json.RawMessage `json:"init_state,omitempty"`
	// Defaults fill a node's unset fault-tolerance fields (Effective).
	Defaults *NodeDefaults `json:"defaults,omitempty"`
}

// Field declares a state key.
type Field struct {
	Reducer Reducer `json:"reducer"`
}

// Node is one workflow step.
type Node struct {
	Kind Kind `json:"kind"`
	// agent: named sub-agent (engine SubAgents; "" means "general").
	// Prompt is a template rendered against state; the child's final
	// text is written to Out.
	Agent  string `json:"agent,omitempty"`
	Prompt string `json:"prompt,omitempty"`
	// model: Schema non-empty requires JSON output validated against
	// it (one retry with the error fed back).
	Schema json.RawMessage `json:"schema,omitempty"`
	// Model names a registered model for a model node; "" uses the run's
	// model. Only valid on model nodes.
	Model string `json:"model,omitempty"`
	// tool: Tool is a registered tool; Input is a JSON template
	// ({{key}} inside string values renders from state).
	Tool  string          `json:"tool,omitempty"`
	Input json.RawMessage `json:"input,omitempty"`
	// compute: Func names a registered deterministic function.
	Func string `json:"func,omitempty"`
	// parallel: Branches are graph names executed concurrently (≤4);
	// each branch's output merges into the parent state key named by
	// the branch graph's Output field.
	Branches []string `json:"branches,omitempty"`
	// subgraph: Graph names another graph; InMap maps parent->child
	// state keys, OutMap maps child->parent state keys.
	Graph string            `json:"graph,omitempty"`
	InMap map[string]string `json:"in_map,omitempty"`
	// OutMap maps child state keys back to parent state keys.
	OutMap map[string]string `json:"out_map,omitempty"`
	// map: Items is the state key path of a JSON array; Graph names the
	// child graph run once per element, with the element in the child's
	// ItemKey (default "item") and its 0-based index in IndexKey. At most
	// Concurrency (1-4, default 1) items run at once and MaxItems (default
	// 50, max 200) bounds the array. Out receives the array of the child
	// graph's Output value per item, in item order.
	Items       string `json:"items,omitempty"`
	ItemKey     string `json:"item_key,omitempty"`
	IndexKey    string `json:"index_key,omitempty"`
	Concurrency int    `json:"concurrency,omitempty"`
	MaxItems    int    `json:"max_items,omitempty"`
	// Out is the state key this node's output is written to.
	Out string `json:"out,omitempty"`
	// Next edges are evaluated in order; the first match wins. No
	// match and no edge means END.
	Next []Edge `json:"next,omitempty"`
	// MaxVisits bounds how many times this node may execute (loop
	// upper bound); 0 means 1.
	MaxVisits int `json:"max_visits,omitempty"`
	// Retry, Timeout (Go duration, per attempt) and OnError are the
	// node's fault tolerance (design 22 F1; see policy.go). Retry and
	// Timeout apply to model, tool, compute and agent nodes.
	Retry   *RetryPolicy `json:"retry,omitempty"`
	Timeout string       `json:"timeout,omitempty"`
	OnError *ErrorRoute  `json:"on_error,omitempty"`
	// Cache reuses the output for identical inputs (design 22 F3).
	Cache *CachePolicy `json:"cache,omitempty"`
}

// Limits of a map node (and parallel fan-out); hosts may change them at
// startup, before graphs are validated or run.
var (
	MaxMapConcurrency  = 4
	MaxMapItems        = 200
	DefaultMapMaxItems = 50
)

// ItemKeyOrDefault is the child state key receiving the element.
func (n Node) ItemKeyOrDefault() string {
	if n.ItemKey == "" {
		return "item"
	}
	return n.ItemKey
}

// Edge is a conditional transition. When nil it is unconditional.
type Edge struct {
	To   string `json:"to"`
	When *Cond  `json:"when,omitempty"`
}

// Cond is a state predicate. Key supports dotted paths into JSON
// objects (e.g. "verdict.pass").
type Cond struct {
	Key string `json:"key"`
	// Op: eq | ne | exists | truthy | falsy | contains | not_contains |
	// starts_with | ends_with | gt | gte | lt | lte | empty | not_empty
	Op    string          `json:"op"`
	Value json.RawMessage `json:"value,omitempty"`
}

// Func is a deterministic compute-node function: pure, same input →
// same output, no side effects.
type Func func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error)

// --- state access ----------------------------------------------------------

// Get reads a (possibly dotted) state key; missing keys report nil,false.
func Get(state map[string]json.RawMessage, key string) (json.RawMessage, bool) {
	if v, ok := state[key]; ok {
		return v, true
	}
	i := strings.IndexByte(key, '.')
	if i < 0 {
		return nil, false
	}
	sub, ok := state[key[:i]]
	if !ok {
		return nil, false
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(sub, &m); err != nil {
		return nil, false
	}
	return Get(m, key[i+1:])
}

// Apply folds a node output into a state key with the field's reducer.
func Apply(state map[string]json.RawMessage, f Field, key string, out json.RawMessage) error {
	if len(out) == 0 {
		return nil
	}
	switch f.Reducer {
	case "", ReducerLast:
		state[key] = out
	case ReducerAppend:
		var arr []json.RawMessage
		if cur, ok := state[key]; ok {
			if err := json.Unmarshal(cur, &arr); err != nil {
				return fmt.Errorf("state key %q is not an array for append", key)
			}
		}
		b, err := json.Marshal(append(arr, out))
		if err != nil {
			return err
		}
		state[key] = b
	case ReducerMerge:
		var m map[string]json.RawMessage
		if cur, ok := state[key]; ok {
			if err := json.Unmarshal(cur, &m); err != nil {
				return fmt.Errorf("state key %q is not an object for merge", key)
			}
		}
		if m == nil {
			m = map[string]json.RawMessage{}
		}
		var add map[string]json.RawMessage
		if err := json.Unmarshal(out, &add); err != nil {
			return fmt.Errorf("merge output for %q is not an object", key)
		}
		for k, v := range add {
			m[k] = v
		}
		b, err := json.Marshal(m)
		if err != nil {
			return err
		}
		state[key] = b
	case ReducerSum:
		var a, b float64
		if cur, ok := state[key]; ok {
			if err := json.Unmarshal(cur, &a); err != nil {
				return fmt.Errorf("state key %q is not numeric for sum", key)
			}
		}
		if err := json.Unmarshal(out, &b); err != nil {
			return fmt.Errorf("sum output for %q is not numeric", key)
		}
		raw, err := json.Marshal(a + b)
		if err != nil {
			return err
		}
		state[key] = raw
	default:
		return fmt.Errorf("unknown reducer %q", f.Reducer)
	}
	return nil
}

// Eval checks a condition against state.
func (c *Cond) Eval(state map[string]json.RawMessage) bool {
	v, ok := Get(state, c.Key)
	switch c.Op {
	case "exists":
		return ok
	case "eq":
		return ok && jsonEq(v, c.Value)
	case "ne":
		return !ok || !jsonEq(v, c.Value)
	case "truthy":
		return ok && truthy(v)
	case "falsy":
		return !ok || !truthy(v)
	case "contains":
		return ok && contains(v, c.Value)
	case "not_contains":
		return !(ok && contains(v, c.Value))
	case "starts_with", "ends_with":
		var s, operand string
		if !ok || json.Unmarshal(v, &s) != nil || json.Unmarshal(c.Value, &operand) != nil {
			return false
		}
		if c.Op == "starts_with" {
			return strings.HasPrefix(s, operand)
		}
		return strings.HasSuffix(s, operand)
	case "gt", "gte", "lt", "lte":
		a, aok := number(v)
		var b float64
		if !ok || !aok || json.Unmarshal(c.Value, &b) != nil {
			return false
		}
		switch c.Op {
		case "gt":
			return a > b
		case "gte":
			return a >= b
		case "lt":
			return a < b
		}
		return a <= b
	case "empty":
		return !ok || isEmpty(v)
	case "not_empty":
		return ok && !isEmpty(v)
	}
	return false
}

// contains: substring for a string value and operand; any element equal to
// the operand for an array value; false otherwise.
func contains(v, operand json.RawMessage) bool {
	var x any
	if json.Unmarshal(v, &x) != nil {
		return false
	}
	switch t := x.(type) {
	case string:
		var op string
		if json.Unmarshal(operand, &op) != nil {
			return false
		}
		return strings.Contains(t, op)
	case []any:
		var op any
		if json.Unmarshal(operand, &op) != nil {
			return false
		}
		for _, e := range t {
			if reflect.DeepEqual(e, op) {
				return true
			}
		}
	}
	return false
}

// number reads a JSON number, or a string holding one (LLM output often
// quotes numbers).
func number(v json.RawMessage) (float64, bool) {
	var x any
	if json.Unmarshal(v, &x) != nil {
		return 0, false
	}
	switch t := x.(type) {
	case float64:
		return t, true
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(t), 64)
		return f, err == nil
	}
	return 0, false
}

// isEmpty: null, "", [] and {} (a missing key is handled by the caller).
func isEmpty(v json.RawMessage) bool {
	var x any
	if json.Unmarshal(v, &x) != nil {
		return false
	}
	switch t := x.(type) {
	case nil:
		return true
	case string:
		return t == ""
	case []any:
		return len(t) == 0
	case map[string]any:
		return len(t) == 0
	}
	return false
}

func jsonEq(a, b json.RawMessage) bool {
	var x, y any
	if json.Unmarshal(a, &x) != nil || json.Unmarshal(b, &y) != nil {
		return false
	}
	return reflect.DeepEqual(x, y)
}

func truthy(v json.RawMessage) bool {
	var x any
	if json.Unmarshal(v, &x) != nil {
		return false
	}
	switch t := x.(type) {
	case bool:
		return t
	case string:
		return t != ""
	case float64:
		return t != 0
	case nil:
		return false
	}
	return true
}

// Digest computes a canonical sha256 of the definition: node/edge/state
// maps are sorted, so two equivalent definitions share a digest.
func (g Graph) Digest() string {
	b, _ := json.Marshal(g) // struct fields ordered; maps marshal sorted
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// --- builder ----------------------------------------------------------------

// B builds a graph fluently.
type B struct{ g Graph }

// New starts a graph definition.
func New(name, version string) *B {
	return &B{g: Graph{
		Name: name, Version: version,
		State: map[string]Field{}, Nodes: map[string]Node{},
	}}
}

// State declares a state key with a reducer ("" = last).
func (b *B) State(key string, r Reducer) *B {
	b.g.State[key] = Field{Reducer: r}
	return b
}

// Agent adds an agent node.
func (b *B) Agent(name, agent, prompt, out string, next ...Edge) *B {
	b.g.Nodes[name] = Node{Kind: KindAgent, Agent: agent, Prompt: prompt,
		Out: out, Next: next}
	return b
}

// Model adds a model node (schema may be nil).
func (b *B) Model(name, prompt, out string, schema json.RawMessage, next ...Edge) *B {
	b.g.Nodes[name] = Node{Kind: KindModel, Prompt: prompt, Schema: schema,
		Out: out, Next: next}
	return b
}

// Tool adds a tool node.
func (b *B) Tool(name, tool string, input json.RawMessage, out string, next ...Edge) *B {
	b.g.Nodes[name] = Node{Kind: KindTool, Tool: tool, Input: input,
		Out: out, Next: next}
	return b
}

// Compute adds a compute node.
func (b *B) Compute(name, fn string, out string, next ...Edge) *B {
	b.g.Nodes[name] = Node{Kind: KindCompute, Func: fn, Out: out, Next: next}
	return b
}

// Interrupt adds a human-in-the-loop node; the provided value goes to Out.
func (b *B) Interrupt(name, out string, next ...Edge) *B {
	b.g.Nodes[name] = Node{Kind: KindInterrupt, Out: out, Next: next}
	return b
}

// Parallel adds a parallel node.
func (b *B) Parallel(name string, branches []string, out string, next ...Edge) *B {
	b.g.Nodes[name] = Node{Kind: KindParallel, Branches: branches,
		Out: out, Next: next}
	return b
}

// Subgraph adds a subgraph node.
func (b *B) Subgraph(name, graph string, in, out map[string]string, outKey string, next ...Edge) *B {
	b.g.Nodes[name] = Node{Kind: KindSubgraph, Graph: graph,
		InMap: in, OutMap: out, Out: outKey, Next: next}
	return b
}

// Map adds a map node: the child graph runs once per element of the array
// at state key items (element in itemKey, index in indexKey when set).
func (b *B) Map(name, items, graphName, itemKey, indexKey string, concurrency, maxItems int, out string, next ...Edge) *B {
	b.g.Nodes[name] = Node{Kind: KindMap, Items: items, Graph: graphName, ItemKey: itemKey,
		IndexKey: indexKey, Concurrency: concurrency, MaxItems: maxItems, Out: out, Next: next}
	return b
}

// InitStateValue seeds a state key at the start of a run.
func (b *B) InitStateValue(key string, v json.RawMessage) *B {
	if b.g.InitState == nil {
		b.g.InitState = map[string]json.RawMessage{}
	}
	b.g.InitState[key] = v
	return b
}

// Edge appends an edge to an existing node.
func (b *B) Edge(node, to string, when *Cond) *B {
	n := b.g.Nodes[node]
	n.Next = append(n.Next, Edge{To: to, When: when})
	b.g.Nodes[node] = n
	return b
}

// MaxVisits sets a node's loop bound.
func (b *B) MaxVisits(node string, n int) *B {
	nd := b.g.Nodes[node]
	nd.MaxVisits = n
	b.g.Nodes[node] = nd
	return b
}

// StartFrom sets the entry node; OutputKey sets the result key.
func (b *B) StartFrom(start string) *B { b.g.Start = start; return b }

// OutputKey sets the result key.
func (b *B) OutputKey(key string) *B { b.g.Output = key; return b }

// Build returns the definition (validation is the caller's choice via
// Validate with the registries in scope).
func (b *B) Build() Graph { return b.g }

// sortedNodes returns node names in order (deterministic traversal).
func sortedNodes(m map[string]Node) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// ModelOutput is a model node's output: the reply parsed as JSON when it
// is JSON, else the reply as a JSON string.
func ModelOutput(text string) json.RawMessage {
	var v any
	if json.Unmarshal([]byte(strings.TrimSpace(text)), &v) == nil {
		b, _ := json.Marshal(v)
		return b
	}
	b, _ := json.Marshal(text)
	return b
}
