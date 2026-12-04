package flow

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
)

type field struct {
	index []int
	name  string
	typ   reflect.Type
	mode  string
}

type schema[S any] struct {
	fields []field
	byName map[string]field
}

func newSchema[S any]() (*schema[S], error) {
	t := reflect.TypeFor[S]()
	if t.Kind() != reflect.Struct {
		return nil, fmt.Errorf("flow: state schema must be a struct, got %s", t)
	}
	sc := &schema[S]{byName: map[string]field{}}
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
		fd := field{index: f.Index, name: name, typ: f.Type, mode: f.Tag.Get("reduce")}
		if err := fd.check(); err != nil {
			errs = append(errs, err)
			continue
		}
		if prev, dup := sc.byName[name]; dup {
			errs = append(errs, fmt.Errorf("flow: fields %v and %v use duplicate channel %q", prev.index, f.Index, name))
			continue
		}
		sc.fields = append(sc.fields, fd)
		sc.byName[name] = fd
	}
	return sc, errors.Join(errs...)
}

func (f field) check() error {
	k := f.typ.Kind()
	ok := map[string]bool{
		"":       true,
		"append": k == reflect.Slice,
		"merge":  k == reflect.Map,
		"sum":    k >= reflect.Int && k <= reflect.Float64,
	}[f.mode]
	if !ok {
		return fmt.Errorf("flow: field %s: reduce %q does not apply to %s", f.name, f.mode, f.typ)
	}
	return nil
}

func (sc *schema[S]) writes(update S) []Write {
	v := reflect.ValueOf(update)
	var out []Write
	for _, f := range sc.fields {
		fv := v.FieldByIndex(f.index)
		if fv.IsZero() {
			continue
		}
		raw, err := json.Marshal(fv.Interface())
		out = append(out, Write{Channel: f.name, Value: raw, err: err})
	}
	return out
}

func (sc *schema[S]) decode(values map[string]json.RawMessage) (S, error) {
	var out S
	raw, err := json.Marshal(values)
	if err == nil {
		err = json.Unmarshal(raw, &out)
	}
	if err != nil {
		return out, fmt.Errorf("flow: decode state: %w", err)
	}
	return out, nil
}

func (f field) reduce(old json.RawMessage, upd json.RawMessage) (json.RawMessage, error) {
	if f.mode == "" || len(old) == 0 {
		return cloneRaw(upd), nil
	}
	o, u := reflect.New(f.typ), reflect.New(f.typ)
	if err := json.Unmarshal(old, o.Interface()); err != nil {
		return nil, fmt.Errorf("flow: channel %s: decode state: %w", f.name, err)
	}
	if err := json.Unmarshal(upd, u.Interface()); err != nil {
		return nil, fmt.Errorf("flow: channel %s: decode update: %w", f.name, err)
	}
	ov, uv := o.Elem(), u.Elem()
	switch f.mode {
	case "append":
		ov = reflect.AppendSlice(ov, uv)
	case "merge":
		if ov.IsNil() {
			ov = reflect.MakeMap(f.typ)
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
		return nil, fmt.Errorf("flow: channel %s: %w", f.name, err)
	}
	return raw, nil
}

func cloneRaw(raw json.RawMessage) json.RawMessage {
	if raw == nil {
		return nil
	}
	return append(json.RawMessage(nil), raw...)
}

func cloneValues(values map[string]json.RawMessage) map[string]json.RawMessage {
	out := make(map[string]json.RawMessage, len(values))
	for k, v := range values {
		out[k] = cloneRaw(v)
	}
	return out
}
