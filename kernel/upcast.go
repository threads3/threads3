package kernel

import (
	"maps"

	"github.com/threads3/threads3/kernel/checkpoint"
)

// Upcaster migrates a materialized Checkpoint loaded from storage to the
// current graph schema (e.g. transforming channel values, renaming keys,
// or remapping pending Next task node names after a code upgrade).
// The incoming cp always has full channel values in cp.Values (deltas are
// already resolved before Upcaster runs).
type Upcaster func(cp checkpoint.Checkpoint) (checkpoint.Checkpoint, error)

// WithUpcaster registers a checkpoint migration hook invoked whenever a
// checkpoint is loaded from storage.
func WithUpcaster(fn Upcaster) CompileOption {
	return func(r *Runnable) { r.upcaster = fn }
}

func (r *Runnable) applyUpcast(f *frame) (*frame, error) {
	if r.upcaster == nil || f == nil {
		return f, nil
	}
	cp := *f.Checkpoint
	cp.Values = f.vals.raw()
	if f.Next != nil {
		cp.Next = append([]checkpoint.Task(nil), f.Next...)
	}
	migrated, err := r.upcaster(cp)
	if err != nil {
		return nil, err
	}
	// Copy to avoid mutating cached frame values in place.
	outVals := make(vals, len(migrated.Values))
	for k, v := range migrated.Values {
		outVals[k] = leaf(v)
	}
	migrated.Values = nil
	outCP := migrated
	// Keep the original map reference intact if caller didn't alter Next.
	if outCP.Next == nil && f.Next != nil {
		outCP.Next = nil
	}
	_ = maps.Clone[map[string]*val]
	return &frame{Checkpoint: &outCP, vals: outVals, seg: f.seg}, nil
}
