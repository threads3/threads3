package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/threads3/framework/internal/id"
	"github.com/threads3/framework/kernel/checkpoint"
)

// Snapshot is a thread at one checkpoint (LangGraph's StateSnapshot).
type Snapshot struct {
	ThreadID     string
	CheckpointID string
	ParentID     string
	Step         int
	Source       string
	State        State
	// Next lists the nodes scheduled for the next step (empty = done).
	Next       []string
	Interrupts []PendingInterrupt
	CreatedAt  time.Time
}

// Config addresses this snapshot (time travel: Invoke from it, or
// UpdateState on it to fork).
func (s Snapshot) Config() Config { return Config{ThreadID: s.ThreadID, CheckpointID: s.CheckpointID} }

// GetState returns the thread at cfg (latest unless CheckpointID is set).
func (r *Runnable) GetState(ctx context.Context, cfg Config) (*Snapshot, error) {
	cp, err := r.getCheckpoint(ctx, cfg.ThreadID, cfg.CheckpointID)
	if err != nil {
		if errors.Is(err, checkpoint.ErrNotFound) {
			return nil, ErrNoThread
		}
		return nil, err
	}
	return r.snapshot(ctx, cp)
}

// Saver is the checkpointer the Runnable stores its threads in.
func (r *Runnable) Saver() checkpoint.Saver { return r.saver }

// History lists the thread's checkpoints, newest first (limit 0 = all).
func (r *Runnable) History(ctx context.Context, threadID string, limit int) ([]Snapshot, error) {
	cps, err := r.listCheckpoints(ctx, threadID, limit)
	if err != nil {
		return nil, err
	}
	out := make([]Snapshot, 0, len(cps))
	for i := range cps {
		s, err := r.snapshot(ctx, &cps[i])
		if err != nil {
			return nil, err
		}
		out = append(out, *s)
	}
	return out, nil
}

func (r *Runnable) snapshot(ctx context.Context, cp *checkpoint.Checkpoint) (*Snapshot, error) {
	recs, err := r.sv(ctx).Records(ctx, cp.ThreadID, cp.ID)
	if err != nil {
		return nil, err
	}
	s := &Snapshot{ThreadID: cp.ThreadID, CheckpointID: cp.ID, ParentID: cp.ParentID, Step: cp.Step, Source: cp.Source,
		State: State{cache: r.dc, values: cp.Values}, Interrupts: viewOf(recs).list(cp), CreatedAt: cp.CreatedAt}
	for _, t := range cp.Next {
		s.Next = append(s.Next, t.Node)
	}
	return s, nil
}

// UpdateState writes to the thread at cfg as if node asNode had returned
// ws (LangGraph's update_state): reducers apply, and the next tasks follow
// asNode's edges (asNode "" keeps the checkpoint's scheduled nodes). On a
// past checkpoint this forks the thread; on a thread without checkpoints
// (and asNode set) it starts the thread. Returns the new checkpoint.
func (r *Runnable) UpdateState(ctx context.Context, cfg Config, asNode string, ws ...Write) (Config, error) {
	lctx, release, err := r.acquire(ctx, cfg.ThreadID)
	if err != nil {
		return Config{}, err
	}
	defer release()
	out, err := r.updateState(lctx, cfg, asNode, ws...)
	return out, leaseErr(lctx, err)
}

func (r *Runnable) updateState(ctx context.Context, cfg Config, asNode string, ws ...Write) (Config, error) {
	base, err := r.getCheckpoint(ctx, cfg.ThreadID, cfg.CheckpointID)
	switch {
	case errors.Is(err, checkpoint.ErrNotFound) && cfg.CheckpointID == "" && asNode != "":
		// a new thread starting as if asNode had run (seed a thread from
		// state kept elsewhere)
		base, err = &checkpoint.Checkpoint{ThreadID: cfg.ThreadID, Step: -1}, nil
	case errors.Is(err, checkpoint.ErrNotFound):
		return Config{}, ErrNoThread
	case err != nil:
		return Config{}, err
	}
	if asNode != "" && asNode != START && r.g.nodes[asNode] == nil {
		return Config{}, fmt.Errorf("kernel: UpdateState as unknown node %q", asNode)
	}
	cws, err := toCk(ws)
	if err != nil {
		return Config{}, err
	}
	vals, err := r.apply(base.Values, [][]checkpoint.Write{cws})
	if err != nil {
		return Config{}, err
	}
	step := base.Step + 1
	var next []checkpoint.Task
	if asNode == "" {
		for i, t := range base.Next {
			t.ID = fmt.Sprintf("%d:%s:%d", step, t.Node, i)
			next = append(next, t)
		}
	} else if next, err = r.schedule(step, []ranTask{{node: asNode}}, State{cache: r.dc, values: vals}); err != nil {
		return Config{}, err
	}
	cp := checkpoint.Checkpoint{ThreadID: cfg.ThreadID, ID: id.New("ckpt"), ParentID: base.ID, Step: step, Source: checkpoint.SourceUpdate,
		Values: vals, Next: next, CreatedAt: time.Now().UTC()}
	if err := r.putCheckpoint(ctx, &cp, base); err != nil {
		return Config{}, err
	}
	return Config{ThreadID: cfg.ThreadID, CheckpointID: cp.ID}, nil
}

// DecodeState decodes the whole state into a struct whose json field names
// match the channel names (a convenience for reading results).
func DecodeState[T any](s State) (T, error) {
	var out T
	raw, err := json.Marshal(s.values)
	if err != nil {
		return out, err
	}
	return out, json.Unmarshal(raw, &out)
}
