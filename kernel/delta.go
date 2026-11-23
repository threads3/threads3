package kernel

import (
	"bytes"
	"container/list"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"sync"

	"github.com/threads3/threads3/kernel/checkpoint"
)

// Checkpoints are stored as deltas against their parent: unchanged
// channels by name, list channels that only grew (messages, files, ...)
// by their new items, the rest in full — so a long thread no longer
// writes its whole history at every step. Chains are segmented to bound
// reconstruction without rewriting the history: every segmentLen-th
// checkpoint is an anchor, a delta against the previous anchor (the
// segment's new items once), and only every maxAnchors-th anchor is
// stored in full. A chain is at most maxAnchors + segmentLen hops; a
// cold load reads the segment with one List and the anchors behind it
// one Get each (coldChain). Resolved checkpoints of recent steps are kept
// in memory, shared by the process (the next step's base is almost
// always there); others are rebuilt from the saver.
const (
	segmentLen    = 64
	maxAnchors    = 64
	fullCacheSize = 256      // entries
	fullCacheMax  = 64 << 20 // bytes (approximate: shared values count once per entry)
)

// segment places a resolved checkpoint in the stored chain: hops since
// its anchor (0: it is an anchor or full) and that anchor.
type segment struct {
	hops   int
	anchor *anchorRef
}

// anchorRef is an anchor (or full) checkpoint: level = anchors between
// it and the full checkpoint (= its depth).
type anchorRef struct {
	id    string
	vals  vals
	level int
}

func (s segment) depth() int { return s.anchor.level + s.hops }

// fullSegment is the segment of a checkpoint stored in full.
func fullSegment(id string, vs vals) segment {
	return segment{anchor: &anchorRef{id: id, vals: vs}}
}

// next is the segment of a checkpoint following one in s: the next hop,
// or (anchor) a new anchor after s's.
func (s segment) next(id string, vs vals, anchor bool) segment {
	if anchor {
		return segment{anchor: &anchorRef{id: id, vals: vs, level: s.anchor.level + 1}}
	}
	return segment{hops: s.hops + 1, anchor: s.anchor}
}

// resolved caches resolved checkpoint values keyed by (saver identity,
// thread, checkpoint id): Runnables sharing the same Saver instance
// (e.g. an engine worker rebuilding an agent on the same storesaver)
// share warm checkpoints, while distinct Savers (different scopes,
// tenants, or encryption wrappers) never share plaintext state.
var resolved fullCache

type fullCacheKey struct {
	saver  uintptr
	thread string
	id     string
}

// saverID returns a stable identity for the Runnable's Saver so distinct
// Saver instances have isolated cache partitions. Non-pointer Savers fall
// back to the Runnable's own pointer.
func (r *Runnable) saverID() uintptr {
	if r.saver != nil {
		v := reflect.ValueOf(r.saver)
		switch v.Kind() {
		case reflect.Pointer, reflect.Map, reflect.Chan, reflect.Func, reflect.UnsafePointer:
			if p := v.Pointer(); p != 0 {
				return p
			}
		}
	}
	return reflect.ValueOf(r).Pointer()
}

// fullCache keeps resolved checkpoint values bounded by entry count and
// approximate byte size with O(1) FIFO eviction.
type fullCache struct {
	mu    sync.Mutex
	vals  map[fullCacheKey]*list.Element
	order list.List
	bytes int
}

type fullEntry struct {
	key    fullCacheKey
	values vals
	seg    segment
	size   int
}

func (c *fullCache) clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.vals = nil
	c.order.Init()
	c.bytes = 0
}

func (c *fullCache) get(saver uintptr, thread, id string) (fullEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.vals[fullCacheKey{saver: saver, thread: thread, id: id}]
	if !ok {
		return fullEntry{}, false
	}
	return el.Value.(fullEntry), true
}

func (c *fullCache) put(saver uintptr, thread, id string, e fullEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.vals == nil {
		c.vals = map[fullCacheKey]*list.Element{}
	}
	k := fullCacheKey{saver: saver, thread: thread, id: id}
	e.key = k
	e.size = 0
	for _, v := range e.values {
		e.size += v.size
	}
	if old, ok := c.vals[k]; ok {
		c.bytes -= old.Value.(fullEntry).size
		old.Value = e
		c.order.MoveToBack(old)
	} else {
		c.vals[k] = c.order.PushBack(e)
	}
	c.bytes += e.size
	for c.order.Len() > 1 && (c.order.Len() > fullCacheSize || c.bytes > fullCacheMax) {
		front := c.order.Front()
		fe := front.Value.(fullEntry)
		c.bytes -= fe.size
		delete(c.vals, fe.key)
		c.order.Remove(front)
	}
}

// putCheckpoint stores cp as a delta against base (the checkpoint it
// follows; nil or another thread = stored in full).
func (r *Runnable) putCheckpoint(ctx context.Context, cp *frame, base *frame) error {
	return r.putCheckpointWith(ctx, cp, base, nil)
}

// putCheckpointWith stores cp; with ps, in one transaction with the
// result record of base's only task (checkpoint.StepCommitter).
func (r *Runnable) putCheckpointWith(ctx context.Context, cp *frame, base *frame, ps *pendingStep) error {
	stored := *cp.Checkpoint
	stored.Base, stored.Depth, stored.Same, stored.Appended = "", 0, nil, nil
	seg := fullSegment(cp.ID, cp.vals)
	if base != nil && base.ID != "" && base.ThreadID == cp.ThreadID && base.seg.anchor != nil {
		b := base.seg
		switch {
		case b.hops+1 < segmentLen:
			stored = encodeDelta(stored, cp.vals, base.vals)
			stored.Base, seg = base.ID, b.next(cp.ID, cp.vals, false)
		case b.anchor.level+1 < maxAnchors:
			stored = encodeDelta(stored, cp.vals, b.anchor.vals)
			stored.Base, seg = b.anchor.id, b.next(cp.ID, cp.vals, true)
		}
	}
	if stored.Base == "" {
		stored.Values = cp.vals.raw()
	}
	stored.Depth = seg.depth()
	var err error
	sv := r.sv(ctx)
	switch {
	case ps == nil:
		err = sv.Put(ctx, stored)
	default:
		step := checkpoint.StepWrite{ThreadID: base.ThreadID, CheckpointID: base.ID,
			Record: &checkpoint.Record{TaskID: ps.taskID, Kind: checkpoint.KindResult, Data: ps.raw}, Hooks: ps.hooks, Next: &stored}
		if l, ok := sv.(*lazySaver); ok && ps.noop {
			l.hold(step)
		} else {
			err = sv.(checkpoint.StepCommitter).PutSteps(ctx, []checkpoint.StepWrite{step})
		}
	}
	if err != nil {
		return err
	}
	cp.Depth, cp.seg = stored.Depth, seg
	resolved.put(r.saverID(), cp.ThreadID, cp.ID, fullEntry{values: cp.vals, seg: seg})
	return nil
}

// encodeDelta stores in cp only what vs changed since base: unchanged
// channels by name, grown lists by their new items (found through the
// values' lineage, else by comparing bytes), the rest in full.
func encodeDelta(cp checkpoint.Checkpoint, vs, base vals) checkpoint.Checkpoint {
	out := map[string]json.RawMessage{}
	for k, v := range vs {
		old, ok := base[k]
		if !ok {
			out[k] = v.bytes()
			continue
		}
		if v == old {
			cp.Same = append(cp.Same, k)
			continue
		}
		items, ok := v.since(old)
		if !ok {
			nb, ob := v.bytes(), old.bytes()
			switch {
			case bytes.Equal(ob, nb):
				cp.Same = append(cp.Same, k)
				continue
			case grew(ob, nb):
				items, ok = appended(ob, nb), true
			}
		}
		if !ok {
			out[k] = v.bytes()
			continue
		}
		if cp.Appended == nil {
			cp.Appended = map[string]json.RawMessage{}
		}
		cp.Appended[k] = items
	}
	slices.Sort(cp.Same)
	cp.Values = out
	return cp
}

// grew reports whether JSON array v is JSON array old plus items.
func grew(old, v json.RawMessage) bool {
	if len(old) < 2 || len(v) <= len(old) || old[0] != '[' || old[len(old)-1] != ']' || v[len(v)-1] != ']' {
		return false
	}
	if string(old) == "[]" {
		return v[0] == '['
	}
	n := len(old) - 1
	return bytes.Equal(v[:n], old[:n]) && v[n] == ','
}

// appended is the array of the items v adds to old (grew holds).
func appended(old, v json.RawMessage) json.RawMessage {
	if string(old) == "[]" {
		return v
	}
	return append(json.RawMessage("["), v[len(old):]...)
}

// getCheckpoint loads a checkpoint with its values.
func (r *Runnable) getCheckpoint(ctx context.Context, thread, id string) (*frame, error) {
	cp, err := r.sv(ctx).Get(ctx, thread, id)
	if err != nil {
		return nil, err
	}
	known, err := r.coldChain(ctx, cp)
	if err != nil {
		return nil, err
	}
	f, err := r.resolve(ctx, cp, known)
	if err != nil {
		return nil, err
	}
	return r.applyUpcast(f)
}

// coldChain resolves the checkpoints a delta is encoded against when none
// is in memory: the segment behind the latest checkpoint is the thread's
// newest, so one List reads it instead of a Get per hop; the anchors
// behind it (one per segmentLen steps) are read one Get each (nil: not
// needed).
func (r *Runnable) coldChain(ctx context.Context, cp *checkpoint.Checkpoint) (map[string]*frame, error) {
	if cp.Base == "" || cp.Depth < 2 {
		return nil, nil
	}
	sid := r.saverID()
	if _, ok := resolved.get(sid, cp.ThreadID, cp.ID); ok {
		return nil, nil
	}
	if _, ok := resolved.get(sid, cp.ThreadID, cp.Base); ok {
		return nil, nil
	}
	sv := r.sv(ctx)
	cps, err := sv.List(ctx, cp.ThreadID, min(cp.Depth, segmentLen)+1)
	if err != nil {
		return nil, err
	}
	byID := make(map[string]*checkpoint.Checkpoint, len(cps))
	for i := range cps {
		byID[cps[i].ID] = &cps[i]
	}
	var chain []*checkpoint.Checkpoint // newest first
	for id := cp.Base; id != ""; {
		if _, ok := resolved.get(sid, cp.ThreadID, id); ok {
			break
		}
		c := byID[id]
		if c == nil {
			if c, err = sv.Get(ctx, cp.ThreadID, id); err != nil {
				return nil, fmt.Errorf("kernel: checkpoint %s: base %s: %w", cp.ID, id, err)
			}
		}
		chain = append(chain, c)
		id = c.Base
	}
	known := make(map[string]*frame, len(chain))
	for i := len(chain) - 1; i >= 0; i-- {
		f, err := r.resolve(ctx, chain[i], known)
		if err != nil {
			return nil, err
		}
		known[f.ID] = f
	}
	return known, nil
}

// listCheckpoints lists a thread's checkpoints with their values.
func (r *Runnable) listCheckpoints(ctx context.Context, thread string, limit int) ([]*frame, error) {
	cps, err := r.sv(ctx).List(ctx, thread, limit)
	if err != nil {
		return nil, err
	}
	out := make([]*frame, len(cps))
	known := map[string]*frame{}
	for i := len(cps) - 1; i >= 0; i-- { // oldest first: bases resolve before their deltas
		f, err := r.resolve(ctx, &cps[i], known)
		if err != nil {
			return nil, err
		}
		known[f.ID] = f
		uf, err := r.applyUpcast(f)
		if err != nil {
			return nil, err
		}
		out[i] = uf
	}
	return out, nil
}

// resolve turns a stored checkpoint into a frame: a delta's grown lists
// extend the base's values (no copy of the base).
func (r *Runnable) resolve(ctx context.Context, cp *checkpoint.Checkpoint, known map[string]*frame) (*frame, error) {
	stored := *cp
	f := &frame{Checkpoint: &stored}
	stored.Values, stored.Base, stored.Same, stored.Appended = nil, "", nil, nil
	sid := r.saverID()
	if e, ok := resolved.get(sid, cp.ThreadID, cp.ID); ok {
		f.vals, f.seg = e.values, e.seg
		return f, nil
	}
	if cp.Base == "" {
		f.vals = leaves(cp.Values)
		f.seg = fullSegment(cp.ID, f.vals)
		resolved.put(sid, cp.ThreadID, cp.ID, fullEntry{values: f.vals, seg: f.seg})
		return f, nil
	}
	var base vals
	var bseg segment
	if e, ok := resolved.get(sid, cp.ThreadID, cp.Base); ok {
		base, bseg = e.values, e.seg
	} else if b := known[cp.Base]; b != nil {
		base, bseg = b.vals, b.seg
	} else {
		b, err := r.getCheckpoint(ctx, cp.ThreadID, cp.Base)
		if err != nil {
			return nil, fmt.Errorf("kernel: checkpoint %s: base %s: %w", cp.ID, cp.Base, err)
		}
		base, bseg = b.vals, b.seg
	}
	vs := make(vals, len(cp.Values)+len(cp.Same)+len(cp.Appended))
	for k, v := range cp.Values {
		vs[k] = leaf(v)
	}
	for _, k := range cp.Same {
		if b, ok := base[k]; ok {
			vs[k] = b
		}
	}
	for k, items := range cp.Appended {
		if b, ok := base[k]; ok && b.array() {
			vs[k] = b.extend(items)
		} else {
			vs[k] = leaf(items)
		}
	}
	f.vals = vs
	// a delta against an older checkpoint than its parent is an anchor
	f.seg = bseg.next(cp.ID, vs, cp.Base != cp.ParentID)
	resolved.put(sid, cp.ThreadID, cp.ID, fullEntry{values: vs, seg: f.seg})
	return f, nil
}

// Prune deletes a thread's older checkpoints, keeping the newest keep
// (and the ones they are encoded against, back to a full checkpoint), and
// returns how many it deleted. Time travel to a pruned checkpoint is no
// longer possible. The saver must implement checkpoint.Pruner.
func (r *Runnable) Prune(ctx context.Context, thread string, keep int) (int, error) {
	pr, ok := r.saver.(checkpoint.Pruner)
	if !ok {
		return 0, fmt.Errorf("kernel: the checkpointer cannot prune")
	}
	if keep < 1 {
		keep = 1
	}
	lctx, release, err := r.acquire(ctx, thread)
	if err != nil {
		return 0, err
	}
	defer release()
	cps, err := r.saver.List(lctx, thread, 0) // newest first, stored form
	if err != nil || len(cps) <= keep {
		return 0, err
	}
	byID := map[string]*checkpoint.Checkpoint{}
	for i := range cps {
		byID[cps[i].ID] = &cps[i]
	}
	need := map[string]bool{}
	for _, cp := range cps[:keep] {
		for c := byID[cp.ID]; c != nil && !need[c.ID]; c = byID[c.Base] {
			need[c.ID] = true
			if c.Base == "" {
				break
			}
		}
	}
	var drop []string
	for _, cp := range cps[keep:] {
		if !need[cp.ID] {
			drop = append(drop, cp.ID)
		}
	}
	if len(drop) == 0 {
		return 0, nil
	}
	return len(drop), pr.DeleteCheckpoints(lctx, thread, drop)
}
