package kernel_test

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/checkpoint"
	"github.com/threads3/framework/kernel/checkpoint/storesaver"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// countingSaver counts the writes that reach the saver.
type countingSaver struct {
	checkpoint.Saver
	writes atomic.Int64
}

func (c *countingSaver) Put(ctx context.Context, cp checkpoint.Checkpoint) error {
	c.writes.Add(1)
	return c.Saver.Put(ctx, cp)
}

func (c *countingSaver) PutRecord(ctx context.Context, thread, id string, r checkpoint.Record) error {
	c.writes.Add(1)
	return c.Saver.PutRecord(ctx, thread, id, r)
}

// durabilityGraph: three steps; the middle one reports how many writes had
// reached the saver while it ran, the last one may pause.
func durabilityGraph(t *testing.T, sv checkpoint.Saver, seen *atomic.Int64, pause bool, opts ...kernel.CompileOption) *kernel.Runnable {
	t.Helper()
	count := kernel.NewReducedChannel("count", kernel.Sum[int])
	g := kernel.New(count).
		AddNode("a", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			return kernel.Update(count.Set(1)), nil
		}).
		AddNode("b", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			if cs, ok := sv.(*countingSaver); ok && seen != nil {
				seen.Store(cs.writes.Load())
			}
			return kernel.Update(count.Set(10)), nil
		}).
		AddNode("c", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			if pause {
				if _, err := kernel.Interrupt(ctx, "ok?"); err != nil {
					return nil, err
				}
			}
			return kernel.Update(count.Set(100)), nil
		}).
		AddEdge(kernel.START, "a").AddEdge("a", "b").AddEdge("b", "c").AddEdge("c", kernel.END)
	r, err := g.Compile(append([]kernel.CompileOption{kernel.WithCheckpointer(sv)}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func historyLen(t *testing.T, r *kernel.Runnable, thread string) int {
	t.Helper()
	h, err := r.History(context.Background(), thread, 0)
	if err != nil {
		t.Fatal(err)
	}
	return len(h)
}

// Every mode ends with the same stored thread as sync; exit stores nothing
// before the invocation ends.
func TestDurabilityModesStoreTheSameThread(t *testing.T) {
	ctx := context.Background()
	want := -1
	for _, d := range []kernel.Durability{kernel.DurabilitySync, kernel.DurabilityAsync, kernel.DurabilityExit} {
		t.Run(string(d), func(t *testing.T) {
			sv := &countingSaver{Saver: checkpoint.NewMemory()}
			var seen atomic.Int64
			r := durabilityGraph(t, sv, &seen, false)
			cfg := kernel.Thread("t")
			cfg.Durability = d
			res, err := r.Invoke(ctx, cfg, kernel.Values())
			if err != nil {
				t.Fatal(err)
			}
			got, _ := kernel.DecodeState[map[string]int](res.State)
			if got["count"] != 111 {
				t.Fatalf("count = %v", got)
			}
			if d == kernel.DurabilityExit && seen.Load() != 0 {
				t.Fatalf("exit: %d writes reached the saver mid-run", seen.Load())
			}
			if d == kernel.DurabilitySync && seen.Load() == 0 {
				t.Fatal("sync: nothing was stored before step b")
			}
			n := historyLen(t, r, "t")
			if want < 0 {
				want = n
			} else if n != want {
				t.Fatalf("%s stored %d checkpoints, sync %d", d, n, want)
			}
			// a fresh Runnable over the same saver sees the finished thread
			again := durabilityGraph(t, sv, nil, false)
			st, err := again.GetState(ctx, kernel.Thread("t"))
			if err != nil {
				t.Fatal(err)
			}
			if v, _ := kernel.DecodeState[map[string]int](st.State); v["count"] != 111 || len(st.Next) != 0 {
				t.Fatalf("stored state: %v next %v", v, st.Next)
			}
		})
	}
}

// An interrupted invocation stores its progress under exit durability too,
// and the resume continues it.
func TestDurabilityExitStoresAnInterruptedRun(t *testing.T) {
	ctx := context.Background()
	sv := &countingSaver{Saver: checkpoint.NewMemory()}
	r := durabilityGraph(t, sv, nil, true, kernel.WithDurability(kernel.DurabilityExit))
	res, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values())
	if err != nil || !res.Interrupted() {
		t.Fatalf("first run: %v %+v", err, res)
	}
	if sv.writes.Load() == 0 {
		t.Fatal("the interrupted run was not stored")
	}
	fresh := durabilityGraph(t, sv, nil, true, kernel.WithDurability(kernel.DurabilityExit))
	res, err = fresh.Invoke(ctx, kernel.Thread("t"), kernel.Resume("yes"))
	if err != nil || res.Interrupted() {
		t.Fatalf("resume: %v %+v", err, res)
	}
	if got, _ := kernel.DecodeState[map[string]int](res.State); got["count"] != 111 {
		t.Fatalf("count = %v", got)
	}
}

func TestUnknownDurabilityIsRefused(t *testing.T) {
	sv := checkpoint.NewMemory()
	count := kernel.NewReducedChannel("count", kernel.Sum[int])
	g := kernel.New(count).AddNode("a", func(context.Context, kernel.State) (*kernel.Command, error) { return nil, nil }).
		AddEdge(kernel.START, "a")
	if _, err := g.Compile(kernel.WithCheckpointer(sv), kernel.WithDurability("later")); err == nil {
		t.Fatal("compile accepted an unknown durability")
	}
	r, _ := g.Compile(kernel.WithCheckpointer(sv))
	cfg := kernel.Thread("t")
	cfg.Durability = "later"
	if _, err := r.Invoke(context.Background(), cfg, kernel.Values()); err == nil {
		t.Fatal("invoke accepted an unknown durability")
	}
}

// Under exit durability a step whose OnCommit hook writes host rows still
// commits at once, atomically with its outcome; the hook-free steps around
// it are stored at the end.
func TestDurabilityExitKeepsOnCommitAtomic(t *testing.T) {
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()
	steps := kernel.NewReducedChannel("steps", kernel.Append[string])
	exists := func() bool {
		var found bool
		_ = st.Transact(ctx, func(tx store.Tx) error {
			_, err := tx.Tasks().Get(ctx, "acme", "booking-1")
			found = schema.CodeOf(err) != schema.CodeNotFound
			return nil
		})
		return found
	}
	var bookedSeen bool
	g := kernel.New(steps).
		AddNode("plan", func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
			return kernel.Update(steps.Set([]string{"plan"})), nil
		}).
		AddNode("book", func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
			kernel.OnCommit(ctx, func(ctx context.Context, tx store.Tx) error {
				_, err := tx.Tasks().Ensure(ctx, "acme", "booking-1")
				return err
			})
			return kernel.Update(steps.Set([]string{"book"})), nil
		}).
		AddNode("confirm", func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
			bookedSeen = exists() // the hooked step committed before this one ran
			return kernel.Update(steps.Set([]string{"confirm"})), nil
		}).
		AddEdge(kernel.START, "plan").AddEdge("plan", "book").AddEdge("book", "confirm")
	r, err := g.Compile(kernel.WithCheckpointer(storesaver.New(st, "acme")), kernel.WithDurability(kernel.DurabilityExit))
	if err != nil {
		t.Fatal(err)
	}
	res, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values())
	if err != nil {
		t.Fatal(err)
	}
	if got := steps.Get(res.State); len(got) != 3 || !bookedSeen || !exists() {
		t.Fatalf("steps %v, booked before confirm %v", got, bookedSeen)
	}
	again, _ := g.Compile(kernel.WithCheckpointer(storesaver.New(st, "acme")))
	snap, err := again.GetState(ctx, kernel.Thread("t"))
	if err != nil || len(steps.Get(snap.State)) != 3 || len(snap.Next) != 0 {
		t.Fatalf("stored: %v %+v", err, snap)
	}
}

// Under async and exit durability a BeginEffect mark still reaches the
// saver before the effect runs: a crash during the effect must leave the
// task unknown (pending reconciliation), never re-run it silently.
func TestDurabilityStoresEffectMarksAtOnce(t *testing.T) {
	for _, d := range []kernel.Durability{kernel.DurabilityAsync, kernel.DurabilityExit} {
		t.Run(string(d), func(t *testing.T) {
			saver := checkpoint.NewMemory()
			var marked bool
			mail := kernel.NewChannel[string]("mail")
			g := kernel.New(mail).
				AddNode("warmup", func(context.Context, kernel.State) (*kernel.Command, error) {
					return kernel.Update(mail.Set("draft")), nil
				}).
				AddNode("send", func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
					if _, err := kernel.BeginEffect(ctx, "mail"); err != nil {
						return nil, err
					}
					// the effect happens here: the mark must already be stored
					info, _ := kernel.Info(ctx)
					recs, _ := saver.Records(ctx, info.ThreadID, info.CheckpointID)
					for _, r := range recs {
						marked = marked || r.Kind == checkpoint.KindStarted && r.TaskID == info.TaskID
					}
					return kernel.Update(mail.Set("sent")), nil
				}).
				AddEdge(kernel.START, "warmup").AddEdge("warmup", "send").AddEdge("send", kernel.END)
			r := must(t, g, kernel.WithCheckpointer(saver), kernel.WithDurability(d))
			res, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values())
			if err != nil || mail.Get(res.State) != "sent" {
				t.Fatalf("%v %v", err, res)
			}
			if !marked {
				t.Fatal("the effect ran before its BeginEffect mark was stored")
			}
		})
	}
}
