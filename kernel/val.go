package kernel

import (
	"bytes"
	"encoding/json"
	"sync"
	"sync/atomic"

	"github.com/threads3/threads3/kernel/checkpoint"
)

// val is one channel value: immutable JSON. A value an append grew from
// another (Channel.WithAppendTail, a stored delta) keeps only the new
// items and the value it extends, so a step adding messages to a long
// list neither copies nor re-encodes the list; bytes joins the segments
// when the whole value is needed (a full checkpoint, Raw, a decode) and
// keeps the result, which also lets the chain behind it go. A channel
// with a clone function keeps its decoded value on the val.
type val struct {
	tail json.RawMessage // leaf: the value; extended: a JSON array of the new items
	size int             // bytes of the whole value (approximate once extended)
	mu   sync.Mutex
	head *val            // the value this one extends (nil: a leaf, or joined)
	raw  json.RawMessage // the whole value (nil until joined, unless a leaf)
	dec  atomic.Pointer[decoded]
	// grown: a fold from this value claimed its decoded value's spare
	// capacity (the first one may extend it in place; any later fold —
	// a fork, a replay — copies)
	grown atomic.Bool
}

type decoded struct{ v any }

func leaf(raw json.RawMessage) *val { return &val{tail: raw, raw: raw, size: len(raw)} }

// extend is h followed by the items of the JSON array add (h must be an
// array: array reports it).
func (h *val) extend(add json.RawMessage) *val {
	return &val{tail: add, head: h, size: h.size + len(add)}
}

func (v *val) parent() *val {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.head
}

// array reports whether v is a JSON array.
func (v *val) array() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.head != nil || isArray(v.raw)
}

// bytes is the whole value.
func (v *val) bytes() json.RawMessage {
	if v == nil {
		return nil
	}
	var segs []json.RawMessage // newest first
	var prefix json.RawMessage
	for cur := v; ; {
		cur.mu.Lock()
		h, r := cur.head, cur.raw
		cur.mu.Unlock()
		if h == nil {
			prefix = r
			break
		}
		segs = append(segs, cur.tail)
		cur = h
	}
	if len(segs) == 0 {
		return prefix
	}
	out := joinArrays(prefix, segs)
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.head != nil {
		v.raw, v.head = out, nil
	}
	return v.raw
}

// since is the items v added to base, as one JSON array, when v extends
// base (ok false: it does not, or the chain was joined in between).
func (v *val) since(base *val) (json.RawMessage, bool) {
	var segs []json.RawMessage
	for cur := v; cur != base; {
		h := cur.parent()
		if h == nil {
			return nil, false
		}
		segs = append(segs, cur.tail)
		cur = h
	}
	return joinArrays(json.RawMessage(`[]`), segs), true
}

// decoded returns the value decoded as T, decoding it once.
func decodedAs[T any](v *val) (T, error) {
	if d := v.dec.Load(); d != nil {
		if x, ok := d.v.(T); ok {
			return x, nil
		}
	}
	var x T
	if err := json.Unmarshal(v.bytes(), &x); err != nil {
		return x, err
	}
	v.dec.Store(&decoded{x})
	return x, nil
}

func isArray(raw json.RawMessage) bool {
	r := bytes.TrimSpace(raw)
	return len(r) >= 2 && r[0] == '[' && r[len(r)-1] == ']'
}

func emptyArray(raw json.RawMessage) bool {
	r := bytes.TrimSpace(raw)
	return len(bytes.TrimSpace(r[1:len(r)-1])) == 0
}

// joinArrays is the array prefix followed by the items of the arrays
// segs (newest first); none of them is changed.
func joinArrays(prefix json.RawMessage, segs []json.RawMessage) json.RawMessage {
	p := bytes.TrimSpace(prefix)
	n := len(p)
	for _, s := range segs {
		n += len(s)
	}
	out := make(json.RawMessage, 0, n)
	items := !emptyArray(p)
	if items {
		out = append(out, p[:len(p)-1]...)
	} else {
		out = append(out, '[')
	}
	for i := len(segs) - 1; i >= 0; i-- {
		s := bytes.TrimSpace(segs[i])
		body := bytes.TrimSpace(s[1 : len(s)-1])
		if len(body) == 0 {
			continue
		}
		if items {
			out = append(out, ',')
		}
		out = append(out, body...)
		items = true
	}
	return append(out, ']')
}

// vals is a checkpoint's channel values in memory.
type vals map[string]*val

func leaves(raw map[string]json.RawMessage) vals {
	out := make(vals, len(raw))
	for k, v := range raw {
		out[k] = leaf(v)
	}
	return out
}

// raw is every value's JSON (joined where extended).
func (vs vals) raw() map[string]json.RawMessage {
	out := make(map[string]json.RawMessage, len(vs))
	for k, v := range vs {
		out[k] = v.bytes()
	}
	return out
}

// frame is a checkpoint with its channel values in memory: the run loop's
// view of a checkpoint (the embedded Checkpoint's Values, Same and
// Appended are the stored form and stay empty here; seg places it in the
// stored delta chain once stored or resolved).
type frame struct {
	*checkpoint.Checkpoint
	vals vals
	seg  segment
}

func (f *frame) state() State { return State{values: f.vals} }
