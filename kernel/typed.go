package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"reflect"
	"strings"
)

// StateGraph is a graph over a struct state S (LangGraph's
// StateGraph(TypedDict)): every exported field is a channel named by its
// json tag, folded by its `reduce` tag — "append" (slices), "sum"
// (numbers), "merge" (maps) or none (last value).
//
//	type State struct {
//		Messages []string `json:"messages" reduce:"append"`
//		Count    int      `json:"count" reduce:"sum"`
//		Answer   string   `json:"answer"`
//	}
//	g := kernel.NewStateGraph[State]().
//		AddNode("inc", func(ctx context.Context, s State) (State, error) {
//			return State{Count: 1}, nil
//		})
//
// A node returns a partial S: non-zero fields are its writes (to write a
// zero value use a pointer field, or Field / a *Command node).
type StateGraph[S any] struct {
	*Graph
	fields []typedField
}

type typedField struct {
	index []int
	ch    *reflectChannel
}

// Schema is the channel layout of a state struct S: one channel per
// exported field (json name; `reduce:"append|sum|merge"` for reducers).
// NewStateGraph uses it; agentkit's WithStateSchema too.
type Schema[S any] struct {
	fields []typedField
	defs   []ChannelDef
}

// NewSchema derives the channels of S (a struct type).
func NewSchema[S any]() (*Schema[S], error) {
	t := reflect.TypeFor[S]()
	if t.Kind() != reflect.Struct {
		return nil, fmt.Errorf("kernel: state schema must be a struct, got %s", t)
	}
	sc := &Schema[S]{}
	var errs []error
	for _, f := range reflect.VisibleFields(t) {
		if !f.IsExported() || f.Anonymous {
			continue
		}
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if name == "-" {
			continue
		}
		if name == "" {
			name = f.Name
		}
		ch := &reflectChannel{name: name, typ: f.Type, mode: f.Tag.Get("reduce")}
		if err := ch.check(); err != nil {
			errs = append(errs, err)
			continue
		}
		sc.fields = append(sc.fields, typedField{index: f.Index, ch: ch})
		sc.defs = append(sc.defs, ch)
	}
	return sc, errors.Join(errs...)
}

// Channels are the schema's channel definitions.
func (sc *Schema[S]) Channels() []ChannelDef { return sc.defs }

// Writes turns a partial S into writes (its non-zero fields).
func (sc *Schema[S]) Writes(update S) []Write {
	v := reflect.ValueOf(update)
	var out []Write
	for _, f := range sc.fields {
		fv := v.FieldByIndex(f.index)
		if fv.IsZero() {
			continue
		}
		raw, err := json.Marshal(fv.Interface())
		out = append(out, Write{Channel: f.ch.name, Value: raw, err: err})
	}
	return out
}

// Decode reads a State into S (fields without a value stay zero).
func (sc *Schema[S]) Decode(s State) (S, error) { return DecodeState[S](s) }

// NewStateGraph derives the channels from S (a struct type).
func NewStateGraph[S any]() *StateGraph[S] {
	sc, err := NewSchema[S]()
	sg := &StateGraph[S]{}
	if sc == nil {
		sg.Graph = New()
		sg.fail(fmt.Errorf("kernel: StateGraph state must be a struct, got %s", reflect.TypeFor[S]()))
		return sg
	}
	sg.fields = sc.fields
	sg.Graph = New(sc.defs...)
	if err != nil {
		sg.fail(err)
	}
	return sg
}

// Decode reads a State into S.
func (sg *StateGraph[S]) Decode(s State) (S, error) { return DecodeState[S](s) }

// Writes turns a partial S into writes (its non-zero fields).
func (sg *StateGraph[S]) Writes(update S) []Write {
	v := reflect.ValueOf(update)
	var out []Write
	for _, f := range sg.fields {
		fv := v.FieldByIndex(f.index)
		if fv.IsZero() {
			continue
		}
		raw, err := json.Marshal(fv.Interface())
		out = append(out, Write{Channel: f.ch.name, Value: raw, err: err})
	}
	return out
}

// Field is a write of one field by its channel name — for zero values.
func Field(name string, v any) Write {
	raw, err := json.Marshal(v)
	return Write{Channel: name, Value: raw, err: err}
}

// AddNode adds a node returning a partial state.
func (sg *StateGraph[S]) AddNode(name string, fn func(ctx context.Context, s S) (S, error), opts ...NodeOption) *StateGraph[S] {
	sg.Graph.AddNode(name, func(ctx context.Context, st State) (*Command, error) {
		s, err := sg.Decode(st)
		if err != nil {
			return nil, err
		}
		upd, err := fn(ctx, s)
		if err != nil {
			return nil, err
		}
		return Update(sg.Writes(upd)...), nil
	}, opts...)
	return sg
}

// AddCommandNode adds a node returning a Command (routing, Send, zero
// writes); build its writes with Writes / Field.
func (sg *StateGraph[S]) AddCommandNode(name string, fn func(ctx context.Context, s S) (*Command, error), opts ...NodeOption) *StateGraph[S] {
	sg.Graph.AddNode(name, func(ctx context.Context, st State) (*Command, error) {
		s, err := sg.Decode(st)
		if err != nil {
			return nil, err
		}
		return fn(ctx, s)
	}, opts...)
	return sg
}

// AddEdge is Graph.AddEdge (chainable on the typed graph).
func (sg *StateGraph[S]) AddEdge(from, to string) *StateGraph[S] {
	sg.Graph.AddEdge(from, to)
	return sg
}

// AddConditionalEdges routes on the typed state.
func (sg *StateGraph[S]) AddConditionalEdges(from string, route func(S) string, targets ...string) *StateGraph[S] {
	sg.Graph.AddConditionalEdges(from, func(st State) string {
		s, err := sg.Decode(st)
		if err != nil {
			panic(err)
		}
		return route(s)
	}, targets...)
	return sg
}

// AddSendEdges fans out on the typed state; each Send carries a partial
// S as the task's private overlay.
func (sg *StateGraph[S]) AddSendEdges(from string, send func(S) iter.Seq2[string, S]) *StateGraph[S] {
	sg.Graph.AddSendEdges(from, func(st State) []Send {
		s, err := sg.Decode(st)
		if err != nil {
			panic(err)
		}
		var out []Send
		for node, overlay := range send(s) {
			out = append(out, Send{Node: node, Update: sg.Writes(overlay)})
		}
		return out
	})
	return sg
}

// Compile returns a typed runnable.
func (sg *StateGraph[S]) Compile(opts ...CompileOption) (*TypedRunnable[S], error) {
	r, err := sg.Graph.Compile(opts...)
	if err != nil {
		return nil, err
	}
	return &TypedRunnable[S]{Runnable: r, sg: sg}, nil
}

// TypedRunnable is a compiled StateGraph.
type TypedRunnable[S any] struct {
	*Runnable
	sg *StateGraph[S]
}

// Input is new input from a partial S.
func (r *TypedRunnable[S]) Input(s S) *Input { return Values(r.sg.Writes(s)...) }

// Run invokes the thread and decodes the final state. Interrupts are
// returned alongside (check len(pending) > 0).
func (r *TypedRunnable[S]) Run(ctx context.Context, cfg Config, in *Input) (S, []PendingInterrupt, error) {
	res, err := r.Invoke(ctx, cfg, in)
	if res == nil {
		var zero S
		return zero, nil, err
	}
	s, derr := r.sg.Decode(res.State)
	return s, res.Interrupts, errors.Join(err, derr)
}

// reflectChannel is a channel over a struct field type.
type reflectChannel struct {
	name string
	typ  reflect.Type
	mode string
}

func (c *reflectChannel) Name() string  { return c.name }
func (c *reflectChannel) reduced() bool { return c.mode != "" }

func (c *reflectChannel) check() error {
	k := c.typ.Kind()
	ok := map[string]bool{
		"":       true,
		"append": k == reflect.Slice,
		"merge":  k == reflect.Map,
		"sum":    k >= reflect.Int && k <= reflect.Float64,
	}[c.mode]
	if !ok {
		return fmt.Errorf("kernel: field %s: reduce %q does not apply to %s", c.name, c.mode, c.typ)
	}
	return nil
}

func (c *reflectChannel) reduce(old *val, upd json.RawMessage) (*val, error) {
	if c.mode == "" {
		return leaf(upd), nil
	}
	o, u := reflect.New(c.typ), reflect.New(c.typ)
	if old != nil {
		if err := json.Unmarshal(old.bytes(), o.Interface()); err != nil {
			return nil, fmt.Errorf("channel %s: decode state: %w", c.name, err)
		}
	}
	if err := json.Unmarshal(upd, u.Interface()); err != nil {
		return nil, fmt.Errorf("channel %s: decode update: %w", c.name, err)
	}
	ov, uv := o.Elem(), u.Elem()
	switch c.mode {
	case "append":
		ov = reflect.AppendSlice(ov, uv)
	case "merge":
		if ov.IsNil() {
			ov = reflect.MakeMap(c.typ)
		}
		for it := uv.MapRange(); it.Next(); {
			ov.SetMapIndex(it.Key(), it.Value())
		}
	case "sum":
		switch {
		case ov.CanInt():
			ov.SetInt(ov.Int() + uv.Int())
		case ov.CanUint():
			ov.SetUint(ov.Uint() + uv.Uint())
		default:
			ov.SetFloat(ov.Float() + uv.Float())
		}
	}
	raw, err := json.Marshal(ov.Interface())
	if err != nil {
		return nil, err
	}
	return leaf(raw), nil
}
