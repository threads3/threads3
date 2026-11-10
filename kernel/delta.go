package kernel

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"

	"github.com/threads3/framework/kernel/checkpoint"
)

// Checkpoints are stored as deltas against their parent: unchanged
// channels by name, list channels that only grew (messages, files, ...)
// by their new items, the rest in full — so a long thread no longer
// writes its whole history at every step. Every maxDeltaDepth-th
// checkpoint is stored in full to bound reconstruction. Full checkpoints
// of recent steps are kept in memory, shared by the process (the next
// step's base is almost always there); others are rebuilt from the saver.
const (
	maxDeltaDepth = 16
	fullCacheSize = 256      // entries
	fullCacheMax  = 64 << 20 // bytes (approximate: shared values count once per entry)
)

// resolved is the process-wide cache of resolved checkpoint values, keyed
// by thread and checkpoint id (ids are unique and a checkpoint never
// changes, so every Runnable and saver can share it: an engine worker
// building a fresh agent still finds the run's latest checkpoint here).
var resolved fullCache

// fullCache keeps resolved checkpoint values by thread and id.
type fullCache struct {
	mu    sync.Mutex
	vals  map[string]fullEntry
	order []string
	bytes int
}

type fullEntry struct {
	values map[string]json.RawMessage
	depth  int
	size   int
}

func (c *fullCache) get(thread, id string) (fullEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.vals[thread+"\x00"+id]
	return e, ok
}

func (c *fullCache) put(thread, id string, e fullEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.vals == nil {
		c.vals = map[string]fullEntry{}
	}
	k := thread + "\x00" + id
	if old, ok := c.vals[k]; ok {
		c.bytes -= old.size
	} else {
		c.order = append(c.order, k)
	}
	for _, v := range e.values {
		e.size += len(v)
	}
	c.vals[k] = e
	c.bytes += e.size
	for len(c.order) > 1 && (len(c.order) > fullCacheSize || c.bytes > fullCacheMax) {
		c.bytes -= c.vals[c.order[0]].size
		delete(c.vals, c.order[0])
		c.order = c.order[1:]
	}
}

// putCheckpoint stores cp (full values) as a delta against base (the full
// checkpoint it follows; nil or another thread = stored in full).
func (r *Runnable) putCheckpoint(ctx context.Context, cp *checkpoint.Checkpoint, base *checkpoint.Checkpoint) error {
	return r.putCheckpointWith(ctx, cp, base, nil)
}

// putCheckpointWith stores cp; with ps, in one transaction with the
// result record of base's only task (checkpoint.StepCommitter).
func (r *Runnable) putCheckpointWith(ctx context.Context, cp *checkpoint.Checkpoint, base *checkpoint.Checkpoint, ps *pendingStep) error {
	stored := *cp
	stored.Base, stored.Depth, stored.Same, stored.Appended = "", 0, nil, nil
	if base != nil && base.ID != "" && base.ThreadID == cp.ThreadID {
		depth := 0
		if e, ok := resolved.get(base.ThreadID, base.ID); ok {
			depth = e.depth
		}
		if depth+1 < maxDeltaDepth {
			stored = encodeDelta(stored, base.Values)
			stored.Base, stored.Depth = base.ID, depth+1
		}
	}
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
	resolved.put(cp.ThreadID, cp.ID, fullEntry{values: cp.Values, depth: stored.Depth})
	return nil
}

// encodeDelta keeps in cp.Values only what differs from base.
func encodeDelta(cp checkpoint.Checkpoint, base map[string]json.RawMessage) checkpoint.Checkpoint {
	vals := map[string]json.RawMessage{}
	for k, v := range cp.Values {
		old, ok := base[k]
		switch {
		case ok && bytes.Equal(old, v):
			cp.Same = append(cp.Same, k)
		case ok && grew(old, v):
			if cp.Appended == nil {
				cp.Appended = map[string]json.RawMessage{}
			}
			cp.Appended[k] = appended(old, v)
		default:
			vals[k] = v
		}
	}
	slices.Sort(cp.Same)
	cp.Values = vals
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

// unappend rebuilds the grown array.
func unappend(old, items json.RawMessage) json.RawMessage {
	if string(old) == "[]" {
		return items
	}
	out := append(append(json.RawMessage{}, old[:len(old)-1]...), ',')
	return append(out, items[1:]...)
}

// getCheckpoint loads a checkpoint with its full values.
func (r *Runnable) getCheckpoint(ctx context.Context, thread, id string) (*checkpoint.Checkpoint, error) {
	cp, err := r.sv(ctx).Get(ctx, thread, id)
	if err != nil {
		return nil, err
	}
	return cp, r.resolve(ctx, cp, nil)
}

// listCheckpoints lists a thread's checkpoints with full values.
func (r *Runnable) listCheckpoints(ctx context.Context, thread string, limit int) ([]checkpoint.Checkpoint, error) {
	cps, err := r.sv(ctx).List(ctx, thread, limit)
	if err != nil {
		return nil, err
	}
	known := map[string]*checkpoint.Checkpoint{}
	for i := range cps {
		known[cps[i].ID] = &cps[i]
	}
	for i := len(cps) - 1; i >= 0; i-- { // oldest first: bases resolve before their deltas
		if err := r.resolve(ctx, &cps[i], known); err != nil {
			return nil, err
		}
	}
	return cps, nil
}

// resolve turns a stored delta into the full checkpoint (in place).
func (r *Runnable) resolve(ctx context.Context, cp *checkpoint.Checkpoint, known map[string]*checkpoint.Checkpoint) error {
	if cp.Base == "" {
		resolved.put(cp.ThreadID, cp.ID, fullEntry{values: cp.Values})
		return nil
	}
	if e, ok := resolved.get(cp.ThreadID, cp.ID); ok {
		cp.Values = e.values
		cp.Base, cp.Same, cp.Appended = "", nil, nil
		return nil
	}
	var base map[string]json.RawMessage
	if e, ok := resolved.get(cp.ThreadID, cp.Base); ok {
		base = e.values
	} else if b := known[cp.Base]; b != nil && b.Base == "" {
		base = b.Values
	} else {
		b, err := r.getCheckpoint(ctx, cp.ThreadID, cp.Base)
		if err != nil {
			return fmt.Errorf("kernel: checkpoint %s: base %s: %w", cp.ID, cp.Base, err)
		}
		base = b.Values
	}
	vals := make(map[string]json.RawMessage, len(cp.Values)+len(cp.Same)+len(cp.Appended))
	for k, v := range cp.Values {
		vals[k] = v
	}
	for _, k := range cp.Same {
		vals[k] = base[k]
	}
	for k, items := range cp.Appended {
		vals[k] = unappend(base[k], items)
	}
	depth := cp.Depth
	cp.Values, cp.Base, cp.Same, cp.Appended = vals, "", nil, nil
	resolved.put(cp.ThreadID, cp.ID, fullEntry{values: vals, depth: depth})
	return nil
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
