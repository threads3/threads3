package sqlite_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/integrations/store/sqlite"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/kernel/checkpoint"
	"github.com/threads3/threads3/kernel/checkpoint/checkpointtest"
	"github.com/threads3/threads3/kernel/checkpoint/storesaver"
	"github.com/threads3/threads3/memory"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/store"
	"github.com/threads3/threads3/tool"
)

func openStore(t *testing.T) store.Store {
	t.Helper()
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

func TestKernelStoreOfSQLite(t *testing.T) {
	if store.KernelStoreOf(nil) != nil {
		t.Fatal("nil store must adapt to nil")
	}
	st := openStore(t)
	ks := store.KernelStoreOf(st)
	ctx := context.Background()
	err := ks.TransactKernel(ctx, func(ktx store.KernelTx) error {
		return ktx.PutCheckpoint(ctx, &store.KernelCheckpointRecord{
			Scope:    "s1",
			ThreadID: "t1",
			ID:       "cp1",
			Body:     []byte(`{"id":"cp1"}`),
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	var got store.KernelCheckpointRecord
	err = ks.ReadKernel(ctx, func(ktx store.KernelTx) (err error) {
		got, err = ktx.GetCheckpoint(ctx, "s1", "t1", "cp1")
		return err
	})
	if err != nil || got.ID != "cp1" {
		t.Fatalf("ReadKernel: %v %+v", err, got)
	}
}

func TestStoreSaverContractAndEncrypted(t *testing.T) {
	checkpointtest.Run(t, storesaver.New(openStore(t), "contract"))

	s, err := checkpoint.Encrypted(storesaver.New(openStore(t), "contract"), bytes.Repeat([]byte{5}, 32))
	if err != nil {
		t.Fatal(err)
	}
	_, c := s.(checkpoint.Committer)
	_, l := s.(checkpoint.Locker)
	_, p := s.(checkpoint.Pruner)
	_, sc := s.(checkpoint.StepCommitter)
	if !c || !l || !p || !sc {
		t.Fatalf("capabilities: committer %v locker %v pruner %v steps %v", c, l, p, sc)
	}
	checkpointtest.Run(t, s)
}

func TestOnCommitAtomicAndExitDurability(t *testing.T) {
	ctx := context.Background()
	st := openStore(t)
	logCh := kernel.NewReducedChannel("log", kernel.Append[string])
	var refuse atomic.Bool
	refuse.Store(true)
	var runs atomic.Int32
	g := kernel.New(logCh).
		AddNode("book", func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
			runs.Add(1)
			kernel.OnCommit(ctx, func(ctx context.Context, tx store.Tx) error {
				if _, err := tx.Tasks().Ensure(ctx, "acme", "booking-1"); err != nil {
					return err
				}
				if refuse.Load() {
					return errors.New("constraint violated")
				}
				return nil
			})
			return kernel.Update(logCh.Set([]string{"booked"})), nil
		}).
		AddEdge(kernel.START, "book")
	r, err := g.Compile(kernel.WithCheckpointer(storesaver.New(st, "acme")))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values()); err == nil {
		t.Fatal("expected the commit to fail")
	}
	exists := func(id string) bool {
		var found bool
		_ = st.Transact(ctx, func(tx store.Tx) error {
			_, err := tx.Tasks().Get(ctx, "acme", id)
			found = schema.CodeOf(err) != schema.CodeNotFound
			return nil
		})
		return found
	}
	if exists("booking-1") {
		t.Fatal("domain write committed although task outcome was not")
	}
	refuse.Store(false)
	res, err := r.Invoke(ctx, kernel.Thread("t"), nil)
	if err != nil || len(logCh.Get(res.State)) != 1 || runs.Load() != 2 || !exists("booking-1") {
		t.Fatalf("%v runs=%d exists=%v", err, runs.Load(), exists("booking-1"))
	}

	// Exit durability still commits OnCommit hooks immediately.
	steps := kernel.NewReducedChannel("steps", kernel.Append[string])
	var bookedSeen bool
	g2 := kernel.New(steps).
		AddNode("plan", func(context.Context, kernel.State) (*kernel.Command, error) {
			return kernel.Update(steps.Set([]string{"plan"})), nil
		}).
		AddNode("book", func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
			kernel.OnCommit(ctx, func(ctx context.Context, tx store.Tx) error {
				_, err := tx.Tasks().Ensure(ctx, "acme", "booking-2")
				return err
			})
			return kernel.Update(steps.Set([]string{"book"})), nil
		}).
		AddNode("confirm", func(context.Context, kernel.State) (*kernel.Command, error) {
			bookedSeen = exists("booking-2")
			return kernel.Update(steps.Set([]string{"confirm"})), nil
		}).
		AddEdge(kernel.START, "plan").AddEdge("plan", "book").AddEdge("book", "confirm")
	r2, err := g2.Compile(kernel.WithCheckpointer(storesaver.New(st, "acme")), kernel.WithDurability(kernel.DurabilityExit))
	if err != nil {
		t.Fatal(err)
	}
	res2, err := r2.Invoke(ctx, kernel.Thread("t2"), kernel.Values())
	if err != nil || len(steps.Get(res2.State)) != 3 || !bookedSeen || !exists("booking-2") {
		t.Fatalf("exit durability: %v %v booked=%v", err, steps.Get(res2.State), bookedSeen)
	}
}

func TestAgentKitCommitProjection(t *testing.T) {
	ctx := context.Background()
	st := openStore(t)
	var fail atomic.Bool
	fail.Store(true)
	var steps []string
	look := tool.Func(tool.Spec{Name: "look", Version: "1", Effect: tool.EffectReadOnly, Description: "look"},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("seen", false), nil })
	m := fake.Script(fake.Call("look", nil), fake.Reply("done"))
	a, err := agentkit.New(m, agentkit.WithTools(look), agentkit.WithCheckpointer(storesaver.New(st, "s")),
		agentkit.WithCommit(func(ctx context.Context, tx store.Tx, c agentkit.Commit) error {
			if c.Node == "tools" && fail.CompareAndSwap(true, false) {
				return errors.New("projection down")
			}
			steps = append(steps, c.Node)
			return tx.Kernel().KVPut(ctx, &store.KVRecord{Scope: "proj", Namespace: "steps", Key: c.Messages[0].ID, Value: []byte(`{}`), Vector: []byte("null")})
		}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", agentkit.Prompt("go")); err == nil {
		t.Fatal("a failing projection must fail the step")
	}
	res, err := a.Invoke(ctx, "t", agentkit.Continue())
	if err != nil || res.Text() != "done" || len(steps) != 3 {
		t.Fatalf("%q %v steps=%v", res.Text(), err, steps)
	}
}

func TestStoreSaverLeasesAndHeldSteps(t *testing.T) {
	ctx := context.Background()
	st := openStore(t)
	out := kernel.NewReducedChannel("out", kernel.Append[string])
	started, release := make(chan struct{}), make(chan struct{})
	var runs, running atomic.Int32
	var overlap atomic.Bool
	g := kernel.New(out).
		AddNode("slow", func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
			if info, _ := kernel.Info(ctx); info.ThreadID != "th" {
				return kernel.Update(out.Set([]string{"x"})), nil
			}
			if running.Add(1) > 1 {
				overlap.Store(true)
			}
			defer running.Add(-1)
			if runs.Add(1) == 1 {
				close(started)
				<-release
			}
			return kernel.Update(out.Set([]string{"x"})), nil
		}).
		AddEdge(kernel.START, "slow")

	a, _ := g.Compile(kernel.WithCheckpointer(storesaver.New(st, "s")))
	b, _ := g.Compile(kernel.WithCheckpointer(storesaver.New(st, "s")), kernel.WithMultitask(kernel.MultitaskReject))
	first := make(chan error, 1)
	go func() { _, err := a.Invoke(ctx, kernel.Thread("th"), kernel.Values()); first <- err }()
	<-started

	if _, err := b.Invoke(ctx, kernel.Thread("th"), kernel.Values()); !errors.Is(err, kernel.ErrThreadBusy) {
		t.Fatalf("reject: %v, want ErrThreadBusy", err)
	}
	close(release)
	if err := <-first; err != nil || overlap.Load() {
		t.Fatalf("first=%v overlap=%v", err, overlap.Load())
	}

	// Renewal notices takeover.
	sv := storesaver.New(st, "s", storesaver.WithLeaseTTL(150*time.Millisecond))
	lctx, unlock, err := sv.LockThread(ctx, "th2", false)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	_ = st.Transact(ctx, func(tx store.Tx) error {
		_, err := tx.Kernel().Lease(ctx, "s", "th2", "thief", time.Now().Add(time.Hour), time.Hour)
		return err
	})
	select {
	case <-lctx.Done():
		if !errors.Is(context.Cause(lctx), kernel.ErrLeaseLost) {
			t.Fatalf("cause=%v", context.Cause(lctx))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("takeover not noticed")
	}

	// PutSteps atomicity.
	s2 := storesaver.New(openStore(t), "s", storesaver.WithoutLeases())
	_ = s2.Put(ctx, checkpoint.Checkpoint{ThreadID: "t", ID: "c1"})
	rec := checkpoint.Record{TaskID: "1:n:0", Kind: checkpoint.KindResult, Data: json.RawMessage(`{}`)}
	failHook := storesaver.Hook(func(context.Context, store.Tx) error { return errors.New("fail") })
	if err := s2.PutSteps(ctx, []checkpoint.StepWrite{{ThreadID: "t", CheckpointID: "c1", Record: &rec, Hooks: []any{failHook}, Next: &checkpoint.Checkpoint{ThreadID: "t", ID: "c2", ParentID: "c1"}}}); err == nil {
		t.Fatal("expected hook failure")
	}
	if cp, _ := s2.Get(ctx, "t", ""); cp == nil || cp.ID != "c1" {
		t.Fatalf("checkpoint advanced despite hook failure: %+v", cp)
	}
}

func TestDeepWithStoreAndMultitask(t *testing.T) {
	ctx := context.Background()
	st := openStore(t)
	m := fake.Script(fake.Reply("one"), fake.Reply("two"))
	for i, want := range []int{2, 4} {
		a, err := deep.New(m, deep.WithStore(st, "tenant"), deep.WithoutGeneralPurpose())
		if err != nil {
			t.Fatal(err)
		}
		res, err := a.Invoke(ctx, "t", agentkit.Prompt("q"))
		if err != nil || len(res.Messages) != want {
			t.Fatalf("round %d: %d messages %v", i, len(res.Messages), err)
		}
		a.Close()
	}

	st2 := openStore(t)
	started, release := make(chan struct{}), make(chan struct{})
	wait := tool.Func(tool.Spec{Name: "wait", Version: "1", Effect: tool.EffectReadOnly, Description: "waits"},
		func(context.Context, tool.Call) (tool.Result, error) {
			close(started)
			<-release
			return tool.TextResult("waited", false), nil
		})
	a, _ := deep.New(fake.Script(fake.Call("wait", nil), fake.Reply("done")),
		deep.WithStore(st2, "tenant"), deep.WithoutGeneralPurpose(), deep.WithTools(wait))
	b, _ := deep.New(fake.Script(fake.Reply("other")),
		deep.WithStore(st2, "tenant"), deep.WithoutGeneralPurpose(), deep.WithMultitask(kernel.MultitaskReject))
	done := make(chan error, 1)
	go func() { _, err := a.Invoke(ctx, "t", agentkit.Prompt("go")); done <- err }()
	<-started
	if _, err := b.Invoke(ctx, "t", agentkit.Prompt("again")); !errors.Is(err, kernel.ErrThreadBusy) {
		t.Fatalf("second agent: %v, want ErrThreadBusy", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestMemoryProjectStoreSQLite(t *testing.T) {
	ctx := context.Background()
	ps := memory.NewProjectStore(openStore(t), "s")
	e1, err := ps.Add(ctx, memory.Entry{Kind: memory.KindProject, Content: "prefers table-driven tests"})
	if err != nil || e1.ID == "" {
		t.Fatalf("add: %v", err)
	}
	hits, err := ps.Search(ctx, "table-driven", 5)
	if err != nil || len(hits) != 1 || hits[0].ID != e1.ID {
		t.Fatalf("search: %v %+v", err, hits)
	}
	if err := ps.Delete(ctx, e1.ID); err != nil {
		t.Fatalf("delete: %v", err)
	}
}
