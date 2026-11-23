package tool

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Typed wraps fn as a Tool whose call input is decoded into In (a struct).
// When spec.InputSchema is empty it is derived from In by reflection:
// `json` tag names (skipping `-` and unexported fields); a field is
// required unless its tag has `omitempty` or it is a pointer; the tags
// `desc:"…"` and `enum:"a,b,c"` add description and a string enum. Go kinds
// map to JSON types; time.Time → {type:string,format:date-time};
// json.RawMessage and any carry no type constraint. The top-level object
// sets additionalProperties:false; decode uses DisallowUnknownFields, so a
// bad call becomes an IsError result "invalid arguments: …".
//
// Like regexp.MustCompile, Typed panics when In cannot be described (not a
// struct, a recursive type, a map with non-string keys, a func or channel
// field): a programming error found when the tool is built, not per call.
func Typed[In any](spec Spec, fn func(ctx context.Context, c Call, in In) (Result, error)) Tool {
	var zero In
	t := reflect.TypeOf(zero)
	if t == nil || t.Kind() != reflect.Struct {
		panic("tool.Typed: In must be a struct type")
	}
	if len(spec.InputSchema) == 0 {
		spec.InputSchema = deriveSchema(t, map[reflect.Type]bool{})
	}
	return &typedTool[In]{spec: spec, fn: fn}
}

type typedTool[In any] struct {
	spec Spec
	fn   func(context.Context, Call, In) (Result, error)
}

func (t *typedTool[In]) Spec() Spec { return t.spec }

func (t *typedTool[In]) Execute(ctx context.Context, c Call) (Result, error) {
	var in In
	raw := c.Input
	if len(bytes.TrimSpace(raw)) == 0 {
		raw = json.RawMessage(`{}`) // no arguments: same as an empty object
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		return TextResult(fmt.Sprintf("invalid arguments: %v", err), true), nil
	}
	return t.fn(ctx, c, in)
}

var timeType = reflect.TypeOf(time.Time{})
var rawType = reflect.TypeOf(json.RawMessage{})
var anyType = reflect.TypeOf((*any)(nil)).Elem()

// SchemaOf derives the JSON schema of a struct value's type (pointers are
// followed) with the same rules as Typed.
func SchemaOf(v any) json.RawMessage {
	t := reflect.TypeOf(v)
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return deriveSchema(t, map[reflect.Type]bool{})
}

// deriveSchema builds a JSON object schema for a struct type; cycles panic.
func deriveSchema(t reflect.Type, in map[reflect.Type]bool) json.RawMessage {
	if in[t] {
		panic(fmt.Sprintf("tool.Typed: recursive type %s is not supported", t))
	}
	in[t] = true
	defer delete(in, t)
	props := map[string]json.RawMessage{}
	var required []string
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		name, opts, skip := jsonName(f)
		if skip {
			continue
		}
		props[name] = fieldSchema(f.Type, in, f)
		if !opts["omitempty"] && f.Type.Kind() != reflect.Pointer {
			required = append(required, name)
		}
	}
	sort.Strings(required)
	var b strings.Builder
	b.WriteString(`{"type":"object","properties":{`)
	names := make([]string, 0, len(props))
	for k := range props {
		names = append(names, k)
	}
	sort.Strings(names)
	for i, k := range names {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "%q:%s", k, props[k])
	}
	b.WriteString(`},"required":[`)
	for i, r := range required {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "%q", r)
	}
	b.WriteString(`],"additionalProperties":false}`)
	return json.RawMessage(b.String())
}

// jsonName extracts the JSON field name and options from the tag.
func jsonName(f reflect.StructField) (string, map[string]bool, bool) {
	tag := f.Tag.Get("json")
	if tag == "-" {
		return "", nil, true
	}
	parts := strings.Split(tag, ",")
	opts := map[string]bool{}
	for _, o := range parts[1:] {
		opts[o] = true
	}
	name := parts[0]
	if name == "" {
		name = f.Name
	}
	return name, opts, false
}

// fieldSchema maps a Go type to a JSON schema, honouring desc/enum/min/max/pattern/default tags.
func fieldSchema(t reflect.Type, in map[reflect.Type]bool, f reflect.StructField) json.RawMessage {
	base := typeSchema(t, in)
	var m map[string]any
	if err := json.Unmarshal(base, &m); err != nil {
		return base // opaque schema (e.g. {}) — tags can't apply
	}
	if d := f.Tag.Get("desc"); d != "" {
		m["description"] = d
	}
	if e := f.Tag.Get("enum"); e != "" {
		vals := strings.Split(e, ",")
		m["type"] = "string"
		m["enum"] = vals
	}
	typ, _ := m["type"].(string)
	if v := f.Tag.Get("min"); v != "" {
		applyBound(m, typ, v, true)
	}
	if v := f.Tag.Get("max"); v != "" {
		applyBound(m, typ, v, false)
	}
	if p := f.Tag.Get("pattern"); p != "" && typ == "string" {
		m["pattern"] = p
	}
	if def := f.Tag.Get("default"); def != "" {
		m["default"] = parseDefault(typ, def)
	}
	out, _ := json.Marshal(m)
	return out
}

func applyBound(m map[string]any, typ, raw string, isMin bool) {
	switch typ {
	case "integer", "number":
		if n, err := strconv.ParseFloat(raw, 64); err == nil {
			if isMin {
				m["minimum"] = n
			} else {
				m["maximum"] = n
			}
		}
	case "string":
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
			if isMin {
				m["minLength"] = n
			} else {
				m["maxLength"] = n
			}
		}
	case "array":
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
			if isMin {
				m["minItems"] = n
			} else {
				m["maxItems"] = n
			}
		}
	}
}

func parseDefault(typ, raw string) any {
	switch typ {
	case "integer":
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
			return n
		}
	case "number":
		if n, err := strconv.ParseFloat(raw, 64); err == nil {
			return n
		}
	case "boolean":
		if b, err := strconv.ParseBool(raw); err == nil {
			return b
		}
	case "string":
		return raw
	default:
		var v any
		if json.Unmarshal([]byte(raw), &v) == nil {
			return v
		}
	}
	return raw
}

func typeSchema(t reflect.Type, in map[reflect.Type]bool) json.RawMessage {
	switch t {
	case timeType:
		return json.RawMessage(`{"type":"string","format":"date-time"}`)
	case rawType:
		return json.RawMessage(`{}`)
	}
	if t == anyType {
		return json.RawMessage(`{}`)
	}
	switch t.Kind() {
	case reflect.String:
		return json.RawMessage(`{"type":"string"}`)
	case reflect.Bool:
		return json.RawMessage(`{"type":"boolean"}`)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return json.RawMessage(`{"type":"integer"}`)
	case reflect.Float32, reflect.Float64:
		return json.RawMessage(`{"type":"number"}`)
	case reflect.Pointer:
		return typeSchema(t.Elem(), in)
	case reflect.Slice, reflect.Array:
		items := typeSchema(t.Elem(), in)
		return json.RawMessage(fmt.Sprintf(`{"type":"array","items":%s}`, items))
	case reflect.Map:
		if t.Key().Kind() != reflect.String {
			panic(fmt.Sprintf("tool.Typed: map key must be string, got %s", t.Key()))
		}
		vals := typeSchema(t.Elem(), in)
		return json.RawMessage(fmt.Sprintf(`{"type":"object","additionalProperties":%s}`, vals))
	case reflect.Struct:
		return deriveSchema(t, in)
	case reflect.Interface:
		return json.RawMessage(`{}`)
	default:
		panic(fmt.Sprintf("tool.Typed: unsupported field type %s", t))
	}
}
