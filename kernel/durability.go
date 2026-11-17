package kernel

import (
	"context"
	"errors"
	"slices"
	"sync"

	"github.com/threads3/framework/kernel/checkpoint"
)

// Durability is when an invocation's checkpoints and task records reach
// the saver (LangGraph's durability modes).
type Durability string

const (
	// DurabilitySync (default) stores every checkpoint and task outcome
	// before the run goes on: a crash loses nothing that finished.
	DurabilitySync Durability = "sync"
	// DurabilityAsync stores them in the background, in order, while the
	// next step runs; the invocation returns only after every write landed
	// (its first write error is the invocation's error). A crash may lose
	// the last steps, which then run again — except effects: a BeginEffect
	// mark is always stored before the effect, so a crash during one
	// leaves it unknown, as under sync.
	DurabilityAsync Durability = "async"
	// DurabilityExit stores them only when the invocation ends — finished,
	// interrupted or failed. A crash loses the whole invocation's progress
	// (BeginEffect marks excepted, as under async); the fastest mode for
	// short runs that are cheap to repeat.
	DurabilityExit Durability = "exit"
)

// WithDurability sets the default durability of the Runnable's
// invocations (Config.Durability overrides it per invocation).
func WithDurability(d Durability) CompileOption {
	return func(r *Runnable) { r.durability = d }
}

func (d Durability) valid() bool {
	return d == "" || d == DurabilitySync || d == DurabilityAsync || d == DurabilityExit
}

// bufSaver is one invocation's view of the saver under the async and exit
// modes. Writes go to an in-memory mirror at once (the invocation reads
// its own writes from it) and to the saver later: in order, by a
// background writer (async) or all at the end (exit). A write carrying
// OnCommit hooks (they commit with the host's transaction) or a
// BeginEffect mark drains what is buffered and goes through at once.
type bufSaver struct {
	owner *Runnable
	inner checkpoint.Saver
	mode  Durability
	ctx   context.Context // writes outlive a cancelled invocation

	send    sync.Mutex // orders mirror + enqueue without blocking the writer
	mu      sync.Mutex
	mem     *checkpoint.Memory
	created map[string]bool // thread + "\x00" + checkpoint written by this invocation
	queue   []checkpoint.StepWrite
	err     error // the first failed background write

	work chan []checkpoint.StepWrite // async: batches for the writer
	wg   sync.WaitGroup              // async: batches not applied yet
	done chan struct{}
}

type bufKey struct{}

// withDurability installs a buffered view of r's saver for one invocation
// (nil under sync durability).
func (r *Runnable) withDurability(ctx context.Context, d Durability) (context.Context, *bufSaver, error) {
	if d == "" {
		d = r.durability
	}
	if !d.valid() {
		return ctx, nil, errors.New("kernel: unknown durability " + string(d))
	}
	if d == "" || d == DurabilitySync {
		return ctx, nil, nil
	}
	b := &bufSaver{owner: r, inner: r.saver, mode: d, ctx: context.WithoutCancel(ctx),
		mem: checkpoint.NewMemory(), created: map[string]bool{}}
	if d == DurabilityAsync {
		b.work, b.done = make(chan []checkpoint.StepWrite, 64), make(chan struct{})
		go b.writer()
	}
	return context.WithValue(ctx, bufKey{}, b), b, nil
}

func (b *bufSaver) writer() {
	defer close(b.done)
	for batch := range b.work {
		b.mu.Lock()
		failed := b.err != nil
		b.mu.Unlock()
		if !failed {
			if err := b.apply(b.ctx, batch); err != nil {
				b.mu.Lock()
				b.err = err
				b.mu.Unlock()
			}
		}
		b.wg.Done()
	}
}

// apply stores steps in the saver: in one call when it stores several
// steps at once, else one write at a time.
func (b *bufSaver) apply(ctx context.Context, steps []checkpoint.StepWrite) error {
	if len(steps) == 0 {
		return nil
	}
	if sc, ok := b.inner.(checkpoint.StepCommitter); ok {
		return sc.PutSteps(ctx, steps)
	}
	for _, st := range steps {
		if st.Record != nil {
			if len(st.Hooks) > 0 {
				c, ok := b.inner.(checkpoint.Committer)
				if !ok {
					return errors.New("kernel: OnCommit hooks need a saver with transactions (checkpoint.Committer)")
				}
				if err := c.PutRecordWith(ctx, st.ThreadID, st.CheckpointID, *st.Record, st.Hooks); err != nil {
					return err
				}
			} else if err := b.inner.PutRecord(ctx, st.ThreadID, st.CheckpointID, *st.Record); err != nil {
				return err
			}
		}
		if st.Next != nil {
			if err := b.inner.Put(ctx, *st.Next); err != nil {
				return err
			}
		}
	}
	return nil
}

// mirror records steps in the in-memory view. b.mu held.
func (b *bufSaver) mirror(steps []checkpoint.StepWrite) {
	for _, st := range steps {
		if st.Record != nil {
			_ = b.mem.PutRecord(b.ctx, st.ThreadID, st.CheckpointID, *st.Record)
		}
		if st.Next != nil {
			_ = b.mem.Put(b.ctx, *st.Next)
			b.created[st.Next.ThreadID+"\x00"+st.Next.ID] = true
		}
	}
}

// write buffers steps; steps that must be stored before the run goes on
// (atOnce) drain the buffer and are stored at once.
func (b *bufSaver) write(ctx context.Context, steps ...checkpoint.StepWrite) error {
	now := slices.ContainsFunc(steps, atOnce)
	b.send.Lock()
	defer b.send.Unlock()
	b.mu.Lock()
	if b.err != nil {
		err := b.err
		b.mu.Unlock()
		return err
	}
	b.mirror(steps)
	if !now && b.mode == DurabilityExit {
		b.queue = append(b.queue, steps...)
		b.mu.Unlock()
		return nil
	}
	b.mu.Unlock()
	if !now {
		b.wg.Add(1)
		b.work <- append([]checkpoint.StepWrite(nil), steps...)
		return nil
	}
	if err := b.drain(ctx); err != nil {
		return err
	}
	return b.apply(ctx, steps)
}

// atOnce: a step carrying OnCommit hooks (they commit with the host's
// transaction) or a BeginEffect mark (it must be stored before the effect
// runs, else a crash during the effect would re-run it instead of leaving
// it unknown).
func atOnce(st checkpoint.StepWrite) bool {
	return len(st.Hooks) > 0 || st.Record != nil && st.Record.Kind == checkpoint.KindStarted
}

// drain stores everything buffered so far and returns the first error.
func (b *bufSaver) drain(ctx context.Context) error {
	if b == nil {
		return nil
	}
	if b.mode == DurabilityAsync {
		b.wg.Wait()
		b.mu.Lock()
		defer b.mu.Unlock()
		return b.err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.err != nil {
		return b.err
	}
	q := b.queue
	b.queue = nil
	if err := b.apply(ctx, q); err != nil {
		b.err = err
		return err
	}
	return nil
}

// close drains the buffer and stops the writer (nil-safe).
func (b *bufSaver) close(ctx context.Context) error {
	if b == nil {
		return nil
	}
	err := b.drain(ctx)
	if b.work != nil {
		close(b.work)
		<-b.done
	}
	return err
}

func (b *bufSaver) Put(ctx context.Context, cp checkpoint.Checkpoint) error {
	return b.write(ctx, checkpoint.StepWrite{ThreadID: cp.ThreadID, Next: &cp})
}

func (b *bufSaver) PutRecord(ctx context.Context, threadID, checkpointID string, r checkpoint.Record) error {
	return b.write(ctx, checkpoint.StepWrite{ThreadID: threadID, CheckpointID: checkpointID, Record: &r})
}

func (b *bufSaver) PutRecordWith(ctx context.Context, threadID, checkpointID string, r checkpoint.Record, hooks []any) error {
	return b.write(ctx, checkpoint.StepWrite{ThreadID: threadID, CheckpointID: checkpointID, Record: &r, Hooks: hooks})
}

func (b *bufSaver) PutSteps(ctx context.Context, steps []checkpoint.StepWrite) error {
	return b.write(ctx, steps...)
}

// Get prefers the invocation's own checkpoints (they are the newest).
func (b *bufSaver) Get(ctx context.Context, threadID, id string) (*checkpoint.Checkpoint, error) {
	if cp, err := b.mem.Get(ctx, threadID, id); err == nil {
		return cp, nil
	}
	return b.inner.Get(ctx, threadID, id)
}

func (b *bufSaver) List(ctx context.Context, threadID string, limit int) ([]checkpoint.Checkpoint, error) {
	own, _ := b.mem.List(ctx, threadID, 0)
	stored, err := b.inner.List(ctx, threadID, limit)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	out := make([]checkpoint.Checkpoint, 0, len(own)+len(stored))
	for _, cps := range [][]checkpoint.Checkpoint{own, stored} {
		for _, cp := range cps {
			if !seen[cp.ID] && (limit <= 0 || len(out) < limit) {
				seen[cp.ID] = true
				out = append(out, cp)
			}
		}
	}
	return out, nil
}

// Records of a checkpoint this invocation wrote come from the mirror (it
// has all of them); of an earlier checkpoint, from the saver after the
// buffer drained.
func (b *bufSaver) Records(ctx context.Context, threadID, checkpointID string) ([]checkpoint.Record, error) {
	b.mu.Lock()
	own := b.created[threadID+"\x00"+checkpointID]
	b.mu.Unlock()
	if own {
		return b.mem.Records(ctx, threadID, checkpointID)
	}
	if err := b.drain(ctx); err != nil {
		return nil, err
	}
	return b.inner.Records(ctx, threadID, checkpointID)
}

func (b *bufSaver) DeleteThread(ctx context.Context, threadID string) error {
	if err := b.drain(ctx); err != nil {
		return err
	}
	_ = b.mem.DeleteThread(ctx, threadID)
	return b.inner.DeleteThread(ctx, threadID)
}

var (
	_ checkpoint.Committer     = (*bufSaver)(nil)
	_ checkpoint.StepCommitter = (*bufSaver)(nil)
)
