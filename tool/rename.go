package tool

import (
	"context"
	"encoding/json"
	"maps"
)

// Renamed presents t under another name and argument names (a tool
// "dialect": the same implementation offered as read_file{path} to one
// agent and read_file{file_path} to another). fields maps t's own argument
// names to the presented ones; the input schema's properties and required
// list are renamed, and calls are translated back before t runs. Name ""
// keeps t's name.
func Renamed(t Tool, name string, fields map[string]string) Tool {
	return RenamedDescribed(t, name, fields, nil)
}

// RenamedDescribed is Renamed that also replaces argument descriptions
// (descs keyed by presented argument name): a dialect whose paths mean
// something else says so in the schema the model reads.
func RenamedDescribed(t Tool, name string, fields, descs map[string]string) Tool {
	sp := t.Spec()
	if name != "" {
		sp.Name = name
	}
	back := map[string]string{}
	for own, shown := range fields {
		back[shown] = own
	}
	sp.InputSchema = describeSchema(renameSchema(sp.InputSchema, fields), descs)
	return &renamed{t: t, spec: sp, back: back}
}

type renamed struct {
	t    Tool
	spec Spec
	back map[string]string
}

func (r *renamed) Spec() Spec { return r.spec }

func (r *renamed) Execute(ctx context.Context, c Call) (Result, error) {
	c.Input = r.own(c.Input)
	return r.t.Execute(ctx, c)
}

// own translates presented argument names back to t's.
func (r *renamed) own(input json.RawMessage) json.RawMessage {
	var in map[string]json.RawMessage
	if len(r.back) == 0 || json.Unmarshal(input, &in) != nil {
		return input
	}
	out := make(map[string]json.RawMessage, len(in))
	for k, v := range in {
		if own, ok := r.back[k]; ok {
			k = own
		}
		out[k] = v
	}
	b, _ := json.Marshal(out)
	return b
}

// RunsLocally forwards LocalRouter (input in the presented names).
func (r *renamed) RunsLocally(input json.RawMessage) bool {
	lr, ok := r.t.(LocalRouter)
	return ok && lr.RunsLocally(r.own(input))
}

// Unwrap returns the presented tool's implementation.
func (r *renamed) Unwrap() Tool { return r.t }

func renameSchema(raw json.RawMessage, fields map[string]string) json.RawMessage {
	if len(fields) == 0 || len(raw) == 0 {
		return raw
	}
	var s map[string]json.RawMessage
	if json.Unmarshal(raw, &s) != nil {
		return raw
	}
	var props map[string]json.RawMessage
	if json.Unmarshal(s["properties"], &props) == nil && props != nil {
		out := maps.Clone(props)
		for own, shown := range fields {
			if v, ok := props[own]; ok {
				delete(out, own)
				out[shown] = v
			}
		}
		s["properties"], _ = json.Marshal(out)
	}
	var req []string
	if json.Unmarshal(s["required"], &req) == nil && req != nil {
		for i, k := range req {
			if shown, ok := fields[k]; ok {
				req[i] = shown
			}
		}
		s["required"], _ = json.Marshal(req)
	}
	b, _ := json.Marshal(s)
	return b
}

func describeSchema(raw json.RawMessage, descs map[string]string) json.RawMessage {
	if len(descs) == 0 || len(raw) == 0 {
		return raw
	}
	var s map[string]json.RawMessage
	var props map[string]map[string]json.RawMessage
	if json.Unmarshal(raw, &s) != nil || json.Unmarshal(s["properties"], &props) != nil {
		return raw
	}
	for k, d := range descs {
		if p, ok := props[k]; ok {
			p["description"], _ = json.Marshal(d)
		}
	}
	s["properties"], _ = json.Marshal(props)
	b, _ := json.Marshal(s)
	return b
}

type callKey struct{}

// WithCall carries the running call in ctx (backends that need its
// workspace: workdir, hidden paths).
func WithCall(ctx context.Context, c Call) context.Context {
	return context.WithValue(ctx, callKey{}, c)
}

// CallFrom returns the call WithCall stored.
func CallFrom(ctx context.Context) (Call, bool) {
	c, ok := ctx.Value(callKey{}).(Call)
	return c, ok
}
