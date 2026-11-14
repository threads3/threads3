// Package storetest is the contract suite every store.Store
// implementation must pass: CAS conflicts, active-run uniqueness under
// concurrency, contiguous event seqs, input dedup and rollback atomicity.
package storetest

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/threads3/framework/kernel/checkpoint"
	"github.com/threads3/framework/kernel/checkpoint/checkpointtest"
	"github.com/threads3/framework/kernel/checkpoint/storesaver"
	"github.com/threads3/framework/kernel/kvstore"
	"github.com/threads3/framework/kernel/kvstore/kvstoretest"
	"github.com/threads3/framework/kernel/kvstore/storekv"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// Factory supplies a fresh, empty store per call.
type Factory func(t *testing.T) store.Store

// Run executes the full contract suite.
func Run(t *testing.T, f Factory) {
	t.Run("CRUD", func(t *testing.T) { testCRUD(t, f(t)) })
	t.Run("RunCAS", func(t *testing.T) { testRunCAS(t, f(t)) })
	t.Run("TaskBusyConcurrent", func(t *testing.T) { testTaskBusyConcurrent(t, f(t)) })
	t.Run("EventSeqConcurrent", func(t *testing.T) { testEventSeqConcurrent(t, f(t)) })
	t.Run("TaskLevelEvents", func(t *testing.T) { testTaskLevelEvents(t, f(t)) })
	t.Run("InputDedup", func(t *testing.T) { testInputDedup(t, f(t)) })
	t.Run("Rollback", func(t *testing.T) { testRollback(t, f(t)) })
	t.Run("ApprovalCAS", func(t *testing.T) { testApprovalCAS(t, f(t)) })
	t.Run("SaveResultIdempotent", func(t *testing.T) { testSaveResultIdempotent(t, f(t)) })
	t.Run("CallExists", func(t *testing.T) { testCallExists(t, f(t)) })
	t.Run("MetaEpoch", func(t *testing.T) { testMetaEpoch(t, f(t)) })
	t.Run("ListChildren", func(t *testing.T) { testListChildren(t, f(t)) })
	t.Run("Resources", func(t *testing.T) { testResources(t, f(t)) })
	t.Run("Memories", func(t *testing.T) { testMemories(t, f(t)) })
	t.Run("Reconciliations", func(t *testing.T) { testReconciliations(t, f(t)) })
	t.Run("Graph", func(t *testing.T) { testGraph(t, f(t)) })
	t.Run("Kernel", func(t *testing.T) { checkpointtest.Run(t, storesaver.New(f(t), "s1")) })
	t.Run("KernelCommitHooks", func(t *testing.T) { testKernelCommitHooks(t, f(t)) })
	t.Run("KernelLeases", func(t *testing.T) { testKernelLeases(t, f(t)) })
	t.Run("KernelDeletes", func(t *testing.T) { testKernelDeletes(t, f(t)) })
	t.Run("KernelStore", func(t *testing.T) {
		kvstoretest.Run(t, func(t *testing.T, index *kvstore.Index, opts ...kvstore.Option) kvstore.Store {
			return storekv.New(f(t), "s1", index, opts...)
		})
	})
	t.Run("KernelStoreScopes", func(t *testing.T) { testKernelStoreScopes(t, f(t)) })
}

// testKernelStoreScopes: scopes never see each other's items, and prefix
// matching is by whole labels even when labels look like SQL patterns.
func testKernelStoreScopes(t *testing.T, s store.Store) {
	ctx := context.Background()
	a, b := storekv.New(s, "a", nil), storekv.New(s, "b", nil)
	for _, ns := range [][]string{{"u_1", "x%"}, {"u_1"}, {"u_12"}, {"uX1"}} {
		if err := a.Put(ctx, ns, "k", map[string]any{"v": 1}); err != nil {
			t.Fatal(err)
		}
	}
	if got, _ := b.Search(ctx, kvstore.Query{}); len(got) != 0 {
		t.Fatalf("scope b sees %d items", len(got))
	}
	got, err := a.Search(ctx, kvstore.Query{Prefix: []string{"u_1"}})
	if err != nil || len(got) != 2 {
		t.Fatalf("prefix u_1: %d %v", len(got), err)
	}
	if got, _ = a.Search(ctx, kvstore.Query{Prefix: []string{"u_1", "x%"}}); len(got) != 1 {
		t.Fatalf("prefix u_1/x%%: %d", len(got))
	}
}

// testKernelLeases: one owner per thread and scope; renewals by the owner,
// takeover only after expiry, release only by the owner.
func testKernelLeases(t *testing.T, s store.Store) {
	ctx := context.Background()
	now := time.Now()
	lease := func(scope, thread, owner string, at time.Time) bool {
		t.Helper()
		var ok bool
		tx(t, s, func(tx store.Tx) (err error) {
			ok, err = tx.Kernel().Lease(ctx, scope, thread, owner, at, time.Minute)
			return err
		})
		return ok
	}
	holds := func(thread, owner string) bool {
		t.Helper()
		var ok bool
		tx(t, s, func(tx store.Tx) (err error) {
			ok, err = tx.Kernel().HoldsLease(ctx, "s1", thread, owner)
			return err
		})
		return ok
	}
	if !lease("s1", "th", "a", now) || !holds("th", "a") || holds("th", "b") {
		t.Fatal("first lease")
	}
	if !lease("s1", "th", "a", now.Add(time.Second)) {
		t.Fatal("the owner renews")
	}
	if lease("s1", "th", "b", now.Add(30*time.Second)) {
		t.Fatal("another owner took a live lease")
	}
	if !lease("s2", "th", "b", now) || !lease("s1", "other", "b", now) {
		t.Fatal("leases are per scope and thread")
	}
	tx(t, s, func(tx store.Tx) error { return tx.Kernel().ReleaseLease(ctx, "s1", "th", "b") })
	if !holds("th", "a") {
		t.Fatal("a non-owner released the lease")
	}
	if !lease("s1", "th", "b", now.Add(2*time.Minute)) || holds("th", "a") || !holds("th", "b") {
		t.Fatal("an expired lease is taken over")
	}
	tx(t, s, func(tx store.Tx) error { return tx.Kernel().ReleaseLease(ctx, "s1", "th", "b") })
	if holds("th", "b") || !lease("s1", "th", "c", now) {
		t.Fatal("release frees the thread")
	}
}

func tx(t *testing.T, s store.Store, fn func(store.Tx) error) {
	t.Helper()
	if err := s.Transact(context.Background(), fn); err != nil {
		t.Fatalf("Transact: %v", err)
	}
}

func mkRun(id, task, status string) *store.RunRecord {
	now := time.Now()
	return &store.RunRecord{
		Scope: "s", ID: id, TaskID: task, Status: status,
		Version: 1, Turn: 0, CreatedAt: now, UpdatedAt: now,
		Output: json.RawMessage(`{"category":"技术","urgency":4}`),
	}
}

func testCRUD(t *testing.T, s store.Store) {
	defer s.Close()
	ctx := context.Background()
	tx(t, s, func(txx store.Tx) error {
		if _, err := txx.Tasks().Ensure(ctx, "s", "t1"); err != nil {
			return err
		}
		if err := txx.Runs().Create(ctx, mkRun("r1", "t1", store.RunQueued)); err != nil {
			return err
		}
		if err := txx.Messages().Append(ctx, &store.MessageRecord{
			RunID: "r1", Seq: 1,
			Message: schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}},
		}); err != nil {
			return err
		}
		return nil
	})
	r, err := s.ReadRun(ctx, "s", "r1")
	if err != nil || r.Status != store.RunQueued {
		t.Fatalf("ReadRun: %v %+v", err, r)
	}
	var gotOut, wantOut any
	if json.Unmarshal(r.Output, &gotOut) != nil ||
		json.Unmarshal(json.RawMessage(`{"category":"技术","urgency":4}`), &wantOut) != nil ||
		!reflect.DeepEqual(gotOut, wantOut) {
		t.Fatalf("output round-trip: %s", r.Output)
	}
	tx(t, s, func(txx store.Tx) error {
		msgs, err := txx.Messages().List(ctx, "s", "r1")
		if err != nil || len(msgs) != 1 || msgs[0].Message.Content[0].Text != "hi" {
			t.Fatalf("messages: %v %+v", err, msgs)
		}
		seq, err := txx.Messages().NextSeq(ctx, "s", "r1")
		if err != nil || seq != 2 {
			t.Fatalf("NextSeq = %d", seq)
		}
		for _, s := range []int64{2, 3} {
			if err := txx.Messages().Append(ctx, &store.MessageRecord{RunID: "r1", Seq: s, Message: schema.Message{ID: fmt.Sprint("m", s), Role: schema.RoleUser,
				Content: []schema.Block{{Type: schema.BlockText, Text: fmt.Sprint("t", s)}}}}); err != nil {
				t.Fatal(err)
			}
		}
		tail, err := txx.Messages().ListFrom(ctx, "s", "r1", 2)
		if err != nil || len(tail) != 2 || tail[0].Seq != 2 || tail[1].Message.Content[0].Text != "t3" {
			t.Fatalf("ListFrom: %v %+v", err, tail)
		}
		if none, err := txx.Messages().ListFrom(ctx, "s", "r1", 9); err != nil || len(none) != 0 {
			t.Fatalf("ListFrom past the end: %v %+v", err, none)
		}
		return nil
	})
	// not found
	if _, err := s.ReadRun(ctx, "s", "nope"); schema.CodeOf(err) != schema.CodeNotFound {
		t.Fatalf("ReadRun missing: %v", err)
	}
}

func testRunCAS(t *testing.T, s store.Store) {
	defer s.Close()
	tx(t, s, func(tx store.Tx) error {
		if _, err := tx.Tasks().Ensure(context.Background(), "s", "t1"); err != nil {
			return err
		}
		return tx.Runs().Create(context.Background(), mkRun("r1", "t1", store.RunQueued))
	})
	r, _ := s.ReadRun(context.Background(), "s", "r1")
	oldV := r.Version
	r.Status = store.RunRunning
	tx(t, s, func(tx store.Tx) error {
		return tx.Runs().Update(context.Background(), &r, r.Version)
	})
	r2, _ := s.ReadRun(context.Background(), "s", "r1")
	if r2.Version != oldV+1 || r2.Status != store.RunRunning {
		t.Fatalf("after CAS: %+v", r2)
	}
	// stale version → conflict
	r3 := r2
	r3.Status = store.RunDraining
	err := s.Transact(context.Background(), func(tx store.Tx) error {
		return tx.Runs().Update(context.Background(), &r3, oldV) // stale
	})
	if schema.CodeOf(err) != schema.CodeStateConflict {
		t.Fatalf("stale CAS: %v", err)
	}
}

func testTaskBusyConcurrent(t *testing.T, s store.Store) {
	defer s.Close()
	tx(t, s, func(tx store.Tx) error {
		_, err := tx.Tasks().Ensure(context.Background(), "s", "t1")
		return err
	})
	const n = 10
	var wg sync.WaitGroup
	var mu sync.Mutex
	var ok int
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			err := s.Transact(context.Background(), func(tx store.Tx) error {
				return tx.Runs().Create(context.Background(),
					mkRun(runID(i), "t1", store.RunQueued))
			})
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				ok++
			} else if schema.CodeOf(err) != schema.CodeTaskBusy {
				t.Errorf("unexpected err: %v", err)
			}
		}(i)
	}
	wg.Wait()
	if ok != 1 {
		t.Fatalf("exactly one create should succeed, got %d", ok)
	}
}

func runID(i int) string { return "r" + string(rune('a'+i)) }

// testTaskLevelEvents: events without a run (Enqueue's input.accepted)
// append with their own per-scope sequence, concurrently too.
func testTaskLevelEvents(t *testing.T, s store.Store) {
	defer s.Close()
	const n = 8
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			if err := s.Transact(context.Background(), func(tx store.Tx) error {
				_, err := tx.Events().Append(context.Background(), &schema.Event{
					Scope: "s", TaskID: "t1", Type: "input.accepted",
					OccurredAt: time.Now(), Data: json.RawMessage(`{}`),
				})
				return err
			}); err != nil {
				t.Errorf("append: %v", err)
			}
		})
	}
	wg.Wait()
	evs, err := s.ReadEvents(context.Background(), store.EventQuery{Scope: "s"})
	if err != nil {
		t.Fatalf("ReadEvents: %v", err)
	}
	seen := map[int64]bool{}
	for _, ev := range evs {
		if seen[ev.Seq] {
			t.Fatalf("duplicate seq %d", ev.Seq)
		}
		seen[ev.Seq] = true
	}
	if len(evs) != n {
		t.Fatalf("got %d task-level events, want %d", len(evs), n)
	}
}

func testEventSeqConcurrent(t *testing.T, s store.Store) {
	defer s.Close()
	tx(t, s, func(tx store.Tx) error {
		if _, err := tx.Tasks().Ensure(context.Background(), "s", "t1"); err != nil {
			return err
		}
		return tx.Runs().Create(context.Background(), mkRun("r1", "t1", store.RunQueued))
	})
	const n = 20
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			err := s.Transact(context.Background(), func(tx store.Tx) error {
				_, err := tx.Events().Append(context.Background(), &schema.Event{
					Scope: "s", RunID: "r1", Type: "test",
					OccurredAt: time.Now(), Data: json.RawMessage(`{}`),
				})
				return err
			})
			if err != nil {
				t.Errorf("append: %v", err)
			}
		}(i)
	}
	wg.Wait()
	evs, err := s.ReadEvents(context.Background(), store.EventQuery{Scope: "s", RunID: "r1"})
	if err != nil {
		t.Fatalf("ReadEvents: %v", err)
	}
	if len(evs) != n {
		t.Fatalf("got %d events", len(evs))
	}
	seen := map[int64]bool{}
	for _, ev := range evs {
		if seen[ev.Seq] {
			t.Fatalf("dup seq %d", ev.Seq)
		}
		seen[ev.Seq] = true
		if ev.SchemaVersion != "1" {
			t.Fatalf("schema_version = %q", ev.SchemaVersion)
		}
	}
	for i := int64(1); i <= n; i++ {
		if !seen[i] {
			t.Fatalf("missing seq %d", i)
		}
	}
}

func testInputDedup(t *testing.T, s store.Store) {
	defer s.Close()
	ctx := context.Background()
	rec := &store.InputRecord{
		Scope: "s", ID: "in1", TaskID: "t1", Mode: store.InputSteer,
		Status: store.InputAccepted, PayloadHash: "h1", CreatedAt: time.Now(),
		Content: []schema.Block{{Type: schema.BlockText, Text: "x"}},
	}
	tx(t, s, func(tx store.Tx) error {
		_, dup, err := tx.Inputs().Insert(ctx, rec)
		if err != nil || dup {
			t.Fatalf("first insert: dup=%v err=%v", dup, err)
		}
		// same payload → dup
		ex, dup, err := tx.Inputs().Insert(ctx, &store.InputRecord{
			Scope: "s", ID: "in1", TaskID: "t1", Mode: store.InputSteer,
			Status: store.InputAccepted, PayloadHash: "h1", CreatedAt: time.Now(),
		})
		if err != nil || !dup || ex == nil {
			t.Fatalf("dup insert: %+v %v %v", ex, dup, err)
		}
		// different payload → state_conflict
		_, _, err = tx.Inputs().Insert(ctx, &store.InputRecord{
			Scope: "s", ID: "in1", TaskID: "t1", Mode: store.InputSteer,
			Status: store.InputAccepted, PayloadHash: "DIFFERENT", CreatedAt: time.Now(),
		})
		if schema.CodeOf(err) != schema.CodeStateConflict {
			t.Fatalf("conflict insert: %v", err)
		}
		return nil
	})
	// status CAS
	tx(t, s, func(tx store.Tx) error {
		_, err := tx.Inputs().UpdateStatus(ctx, "s", "in1",
			[]string{store.InputAccepted}, store.InputApplied)
		return err
	})
	err := s.Transact(ctx, func(tx store.Tx) error {
		_, err := tx.Inputs().UpdateStatus(ctx, "s", "in1",
			[]string{store.InputAccepted}, store.InputApplied)
		return err
	})
	if schema.CodeOf(err) != schema.CodeStateConflict {
		t.Fatalf("stale status: %v", err)
	}
}

func testRollback(t *testing.T, s store.Store) {
	defer s.Close()
	boom := schema.Errorf(schema.CodeInternal, "boom")
	err := s.Transact(context.Background(), func(tx store.Tx) error {
		if _, err := tx.Tasks().Ensure(context.Background(), "s", "t1"); err != nil {
			return err
		}
		return boom
	})
	if err != boom {
		t.Fatalf("err = %v", err)
	}
	tx(t, s, func(tx store.Tx) error {
		_, err := tx.Tasks().Get(context.Background(), "s", "t1")
		if schema.CodeOf(err) != schema.CodeNotFound {
			t.Fatalf("task should not exist: %v", err)
		}
		return nil
	})
}

func testApprovalCAS(t *testing.T, s store.Store) {
	defer s.Close()
	ctx := context.Background()
	tx(t, s, func(tx store.Tx) error {
		return tx.Approvals().Create(ctx, &store.ApprovalRecord{
			Scope: "s", CallID: "c1", RunID: "r1", Decision: store.ApprovalPending,
			Version: 1,
		})
	})
	var wg sync.WaitGroup
	var mu sync.Mutex
	var ok int
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			err := s.Transact(ctx, func(tx store.Tx) error {
				_, err := tx.Approvals().Decide(ctx, "s", "c1",
					store.ApprovalApproved, "actor", 1, time.Now())
				return err
			})
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				ok++
			} else if schema.CodeOf(err) != schema.CodeStateConflict {
				t.Errorf("unexpected: %v", err)
			}
		}(i)
	}
	wg.Wait()
	if ok != 1 {
		t.Fatalf("exactly one decider should win, got %d", ok)
	}
}

func testSaveResultIdempotent(t *testing.T, s store.Store) {
	defer s.Close()
	ctx := context.Background()
	tx(t, s, func(tx store.Tx) error {
		return tx.Calls().Insert(ctx, &store.CallRecord{
			Scope: "s", RunID: "r1", Turn: 0, Idx: 0, CallID: "c1",
			Name: "f", Input: json.RawMessage(`{}`), Status: store.CallDispatching,
			Attempt: 1, UpdatedAt: time.Now(),
		})
	})
	tx(t, s, func(tx store.Tx) error {
		dup, err := tx.Calls().SaveResult(ctx, "s", "c1", 1,
			textResult("done"), store.CallSucceeded, "")
		if err != nil || dup {
			t.Fatalf("first save: dup=%v err=%v", dup, err)
		}
		// repeat → dup, no error
		dup, err = tx.Calls().SaveResult(ctx, "s", "c1", 1,
			textResult("done again"), store.CallSucceeded, "")
		if err != nil || !dup {
			t.Fatalf("second save: dup=%v err=%v", dup, err)
		}
		// older attempt → dup
		dup, err = tx.Calls().SaveResult(ctx, "s", "c1", 0,
			textResult("stale"), store.CallSucceeded, "")
		if err != nil || !dup {
			t.Fatalf("stale save: dup=%v err=%v", dup, err)
		}
		return nil
	})
	tx(t, s, func(tx store.Tx) error {
		c, err := tx.Calls().Get(ctx, "s", "c1")
		if err != nil || c.Status != store.CallSucceeded {
			t.Fatalf("call = %+v %v", c, err)
		}
		if c.Result == nil || c.Result.Content[0].Text != "done" {
			t.Fatalf("result = %+v", c.Result)
		}
		return nil
	})
}

func textResult(s string) *tool.Result {
	return &tool.Result{Content: []schema.Block{{Type: schema.BlockText, Text: s}}}
}

func testCallExists(t *testing.T, s store.Store) {
	defer s.Close()
	ctx := context.Background()
	tx(t, s, func(tx store.Tx) error {
		return tx.Calls().Insert(ctx, &store.CallRecord{
			Scope: "s", RunID: "r1", Turn: 0, Idx: 0, CallID: "cx",
			Name: "f", Input: json.RawMessage(`{}`), Status: store.CallDispatching,
			Attempt: 1, UpdatedAt: time.Now(),
		})
	})
	tx(t, s, func(tx store.Tx) error {
		ok, err := tx.Calls().Exists(ctx, "cx")
		if err != nil || !ok {
			t.Fatalf("Exists(cx): %v %v", ok, err)
		}
		// scope-agnostic: another scope still sees it
		ok, err = tx.Calls().Exists(ctx, "cx")
		if err != nil || !ok {
			t.Fatalf("Exists cross-scope: %v %v", ok, err)
		}
		ok, err = tx.Calls().Exists(ctx, "never-seen")
		if err != nil || ok {
			t.Fatalf("Exists(never-seen): %v %v", ok, err)
		}
		return nil
	})
}

func testMetaEpoch(t *testing.T, s store.Store) {
	defer s.Close()
	tx(t, s, func(tx store.Tx) error {
		e1, err := tx.Meta().NextEpoch(context.Background())
		if err != nil || e1 != 1 {
			t.Fatalf("epoch1 = %d %v", e1, err)
		}
		e2, err := tx.Meta().NextEpoch(context.Background())
		if err != nil || e2 != 2 {
			t.Fatalf("epoch2 = %d %v", e2, err)
		}
		return nil
	})
}

func testListChildren(t *testing.T, s store.Store) {
	defer s.Close()
	ctx := context.Background()
	tx(t, s, func(txx store.Tx) error {
		for _, id := range []string{"t-parent", "t-c1", "t-c2", "t-other"} {
			if _, err := txx.Tasks().Ensure(ctx, "s", id); err != nil {
				return err
			}
		}
		if err := txx.Runs().Create(ctx, mkRun("parent", "t-parent", store.RunQueued)); err != nil {
			return err
		}
		c1 := mkRun("child1", "t-c1", store.RunQueued)
		c1.ParentRunID, c1.ParentCallID = "parent", "call-1"
		c1.Principal = "user:alice"
		c2 := mkRun("child2", "t-c2", store.RunSucceeded)
		c2.ParentRunID, c2.ParentCallID = "parent", "call-2"
		// Timestamps differing only in trailing fractional zeros: text-
		// stored times must still order chronologically (child1 first).
		base := time.Date(2026, 1, 2, 3, 4, 5, 544020000, time.UTC)
		c1.CreatedAt, c1.UpdatedAt = base, base
		c2.CreatedAt, c2.UpdatedAt = base.Add(1000), base.Add(1000) // .544021

		if err := txx.Runs().Create(ctx, c1); err != nil {
			return err
		}
		if err := txx.Runs().Create(ctx, c2); err != nil {
			return err
		}
		other := mkRun("other", "t-other", store.RunQueued)
		other.ParentRunID = "unrelated"
		return txx.Runs().Create(ctx, other)
	})
	tx(t, s, func(txx store.Tx) error {
		kids, err := txx.Runs().ListChildren(ctx, "s", "parent")
		if err != nil || len(kids) != 2 {
			t.Fatalf("ListChildren: %v %+v", err, kids)
		}
		if kids[0].ID != "child1" || kids[1].ID != "child2" {
			t.Fatalf("order: %+v", kids)
		}
		if kids[0].ParentCallID != "call-1" || kids[0].Principal != "user:alice" || kids[1].Principal != "" {
			t.Fatalf("parent_call_id: %+v", kids[0])
		}
		// Scope isolation.
		kids, err = txx.Runs().ListChildren(ctx, "other-scope", "parent")
		if err != nil || len(kids) != 0 {
			t.Fatalf("cross-scope children: %+v", kids)
		}
		return nil
	})
}

func testResources(t *testing.T, s store.Store) {
	defer s.Close()
	ctx := context.Background()
	tx(t, s, func(txx store.Tx) error {
		rec := &store.ResourceRecord{
			Scope: "s", ID: "proc_a", RunID: "r1", TaskID: "t1",
			Kind: store.ResourceProcess, PID: 1234, PGID: 1234,
			StartedAtOS: "Mon Jan  2 15:04:05 2006", Command: "sleep 1",
			Status: store.ResourceRunning, LogPath: "/tmp/x.log",
			CreatedAt: time.Now(), UpdatedAt: time.Now(),
		}
		if err := txx.Resources().Insert(ctx, rec); err != nil {
			return err
		}
		// Idempotent insert.
		dup := *rec
		dup.Command = "different"
		if err := txx.Resources().Insert(ctx, &dup); err != nil {
			return err
		}
		return nil
	})
	tx(t, s, func(txx store.Tx) error {
		rec, err := txx.Resources().Get(ctx, "s", "proc_a")
		if err != nil {
			return err
		}
		if rec.PID != 1234 || rec.Status != store.ResourceRunning || rec.Command != "sleep 1" {
			t.Fatalf("get: %+v", rec)
		}
		// Update: status + exit code + read cursor.
		code := 7
		rec.Status = store.ResourceExited
		rec.ExitCode = &code
		rec.ReadOffset = 42
		rec.UpdatedAt = time.Now()
		if err := txx.Resources().Update(ctx, &rec); err != nil {
			return err
		}
		got, err := txx.Resources().Get(ctx, "s", "proc_a")
		if err != nil {
			return err
		}
		if got.Status != store.ResourceExited || got.ExitCode == nil ||
			*got.ExitCode != 7 || got.ReadOffset != 42 {
			t.Fatalf("after update: %+v", got)
		}
		// ListByRun with and without status filter.
		all, err := txx.Resources().ListByRun(ctx, "s", "r1", nil)
		if err != nil || len(all) != 1 {
			t.Fatalf("ListByRun all: %v %+v", err, all)
		}
		running, err := txx.Resources().ListByRun(ctx, "s", "r1",
			[]string{store.ResourceRunning})
		if err != nil || len(running) != 0 {
			t.Fatalf("ListByRun running: %+v", running)
		}
		exited, err := txx.Resources().ListByRun(ctx, "s", "r1",
			[]string{store.ResourceExited})
		if err != nil || len(exited) != 1 {
			t.Fatalf("ListByRun exited: %+v", exited)
		}
		// ListByStatus across the scope.
		lost, err := txx.Resources().ListByStatus(ctx, "s",
			[]string{store.ResourceLost})
		if err != nil || len(lost) != 0 {
			t.Fatalf("ListByStatus lost: %+v", lost)
		}
		// Missing resource → not_found.
		if _, err := txx.Resources().Get(ctx, "s", "nope"); schema.CodeOf(err) != schema.CodeNotFound {
			t.Fatalf("missing resource: %v", err)
		}
		return nil
	})
}

func testMemories(t *testing.T, s store.Store) {
	defer s.Close()
	ctx := context.Background()
	now := time.Now()
	tx(t, s, func(txx store.Tx) error {
		m := txx.Memories()
		if err := m.Insert(ctx, &store.MemoryRecord{
			Scope: "s", ID: "m1", Kind: store.MemoryProject,
			Content: "prefers tabs", Source: "run_1", CreatedAt: now,
		}); err != nil {
			return err
		}
		if err := m.Insert(ctx, &store.MemoryRecord{
			Scope: "s", ID: "m2", Kind: store.MemoryProject,
			Content: "uses pg", Source: "run_2",
			CreatedAt: now.Add(time.Second),
		}); err != nil {
			return err
		}
		list, err := m.List(ctx, "s", store.MemoryProject)
		if err != nil || len(list) != 2 {
			return fmt.Errorf("list: %v %d", err, len(list))
		}
		if list[0].ID != "m2" { // newest first
			return fmt.Errorf("order: %s first", list[0].ID)
		}
		got, err := m.Get(ctx, "s", "m1")
		if err != nil || got.Content != "prefers tabs" || got.Source != "run_1" {
			return fmt.Errorf("get: %v %+v", err, got)
		}
		if err := m.Delete(ctx, "s", "m1"); err != nil {
			return err
		}
		if _, err := m.Get(ctx, "s", "m1"); schema.CodeOf(err) != schema.CodeNotFound {
			return fmt.Errorf("deleted get: %v", err)
		}
		if err := m.Delete(ctx, "s", "m1"); schema.CodeOf(err) != schema.CodeNotFound {
			return fmt.Errorf("delete absent: %v", err)
		}
		// kind filter
		if err := m.Insert(ctx, &store.MemoryRecord{
			Scope: "s", ID: "m3", Kind: "other", Content: "x",
			CreatedAt: now.Add(2 * time.Second),
		}); err != nil {
			return err
		}
		all, _ := m.List(ctx, "s", "")
		if len(all) != 2 {
			return fmt.Errorf("list all: %d", len(all))
		}
		proj, _ := m.List(ctx, "s", store.MemoryProject)
		if len(proj) != 1 || proj[0].ID != "m2" {
			return fmt.Errorf("list kind: %v", proj)
		}
		// scope isolation
		other, _ := m.List(ctx, "other", "")
		if len(other) != 0 {
			return fmt.Errorf("scope leak: %v", other)
		}
		return nil
	})
}

func testReconciliations(t *testing.T, s store.Store) {
	defer s.Close()
	ctx := context.Background()
	now := time.Now()
	tx(t, s, func(txx store.Tx) error {
		r := txx.Reconciliations()
		stored, inserted, err := r.Dedupe(ctx, &store.ReconciliationRecord{
			Scope: "s", CallID: "c1", Action: "abandon", Actor: "u",
			Note: "n", Source: store.SourceUserAsserted,
			RequestID: "req-1", CreatedAt: now,
		})
		if err != nil || !inserted || stored.Seq != 1 {
			return fmt.Errorf("dedupe insert: %v inserted=%v %+v", err, inserted, stored)
		}
		// Same request_id → returns original, no new row.
		again, inserted, err := r.Dedupe(ctx, &store.ReconciliationRecord{
			Scope: "s", CallID: "c1", Action: "authorize_retry",
			RequestID: "req-1", CreatedAt: now.Add(time.Second),
		})
		if err != nil || inserted || again.Action != "abandon" || again.Seq != 1 {
			return fmt.Errorf("dedupe hit: %v inserted=%v %+v", err, inserted, again)
		}
		// New request_id on the same call → seq 2.
		stored, inserted, err = r.Dedupe(ctx, &store.ReconciliationRecord{
			Scope: "s", CallID: "c1", Action: "authorize_retry",
			RequestID: "req-2", CreatedAt: now.Add(2 * time.Second),
		})
		if err != nil || !inserted || stored.Seq != 2 {
			return fmt.Errorf("seq2: %v %+v", err, stored)
		}
		// Missing request_id → invalid_input.
		if _, _, err := r.Dedupe(ctx, &store.ReconciliationRecord{
			Scope: "s", CallID: "c1", Action: "x", CreatedAt: now,
		}); schema.CodeOf(err) != schema.CodeInvalidInput {
			return fmt.Errorf("empty request_id: %v", err)
		}
		list, err := r.List(ctx, "s", "c1")
		if err != nil || len(list) != 2 || list[0].Action != "abandon" || list[1].Action != "authorize_retry" {
			return fmt.Errorf("list: %v %v", err, list)
		}
		// Scope isolation.
		other, _ := r.List(ctx, "other", "c1")
		if len(other) != 0 {
			return fmt.Errorf("scope leak: %v", other)
		}
		return nil
	})
}

func testGraph(t *testing.T, s store.Store) {
	ctx := context.Background()
	now := time.Now()

	// Checkpoint insert + CAS update + conflict.
	cp := &store.GraphCheckpointRecord{
		Scope: "s", RunID: "r1",
		Frontier:  []string{"a"},
		State:     map[string]json.RawMessage{"k": json.RawMessage(`"v"`)},
		Visits:    map[string]int{"a": 1},
		UpdatedAt: now,
	}
	err := s.Transact(ctx, func(tx store.Tx) error {
		return tx.Graph().PutCheckpoint(ctx, cp, 0)
	})
	if err != nil {
		t.Fatalf("put checkpoint: %v", err)
	}
	err = s.Transact(ctx, func(tx store.Tx) error {
		got, gerr := tx.Graph().GetCheckpoint(ctx, "s", "r1")
		if gerr != nil {
			return gerr
		}
		if got.Checkpoint != 1 || len(got.Frontier) != 1 || got.Visits["a"] != 1 {
			return fmt.Errorf("bad checkpoint: %+v", got)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("get checkpoint: %v", err)
	}
	// Stale CAS fails; fresh CAS succeeds.
	err = s.Transact(ctx, func(tx store.Tx) error {
		cp.Frontier = []string{"b"}
		return tx.Graph().PutCheckpoint(ctx, cp, 0)
	})
	if err == nil {
		t.Fatal("stale CAS accepted")
	}
	err = s.Transact(ctx, func(tx store.Tx) error {
		return tx.Graph().PutCheckpoint(ctx, cp, 1)
	})
	if err != nil {
		t.Fatalf("fresh CAS: %v", err)
	}
	// Missing checkpoint -> not_found.
	err = s.Transact(ctx, func(tx store.Tx) error {
		_, gerr := tx.Graph().GetCheckpoint(ctx, "s", "none")
		return gerr
	})
	if schema.CodeOf(err) != schema.CodeNotFound {
		t.Fatalf("missing checkpoint: %v", err)
	}

	// Steps: insert assigns seq; update writes output; list orders.
	err = s.Transact(ctx, func(tx store.Tx) error {
		for _, key := range []string{"a#1", "b#1"} {
			if err := tx.Graph().InsertStep(ctx, &store.GraphStepRecord{
				Scope: "s", RunID: "r1", StepKey: key, Node: key[:1],
				Status: store.GraphStepRunning, Iteration: 1,
				Input:     json.RawMessage(`{"x":1}`),
				StartedAt: now,
			}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("insert steps: %v", err)
	}
	err = s.Transact(ctx, func(tx store.Tx) error {
		step, gerr := tx.Graph().GetStep(ctx, "s", "r1", "a#1")
		if gerr != nil {
			return gerr
		}
		step.Status = store.GraphStepSucceeded
		step.Output = json.RawMessage(`"done"`)
		step.State = json.RawMessage(`{"answer":"done","n":2}`)
		fin := now
		step.FinishedAt = &fin
		return tx.Graph().UpdateStep(ctx, &step)
	})
	if err != nil {
		t.Fatalf("update step: %v", err)
	}
	err = s.Transact(ctx, func(tx store.Tx) error {
		steps, gerr := tx.Graph().ListSteps(ctx, "s", "r1")
		if gerr != nil {
			return gerr
		}
		if len(steps) != 2 || steps[0].StepKey != "a#1" || steps[1].StepKey != "b#1" {
			return fmt.Errorf("bad step order: %+v", steps)
		}
		if steps[0].Seq != 1 || steps[1].Seq != 2 {
			return fmt.Errorf("bad seqs: %d %d", steps[0].Seq, steps[1].Seq)
		}
		if string(steps[0].Output) != `"done"` {
			return fmt.Errorf("output not persisted: %s", steps[0].Output)
		}
		// state snapshot (time travel): round-trips, absent until set
		var st map[string]any
		if json.Unmarshal(steps[0].State, &st) != nil || st["answer"] != "done" || st["n"] != float64(2) {
			return fmt.Errorf("state not persisted: %s", steps[0].State)
		}
		if steps[1].State != nil {
			return fmt.Errorf("unset state read back as %s", steps[1].State)
		}
		if one, gerr := tx.Graph().GetStep(ctx, "s", "r1", "a#1"); gerr != nil || len(one.State) == 0 {
			return fmt.Errorf("GetStep state: %s %v", one.State, gerr)
		}
		_, gerr = tx.Graph().GetStep(ctx, "s", "r1", "nope")
		if schema.CodeOf(gerr) != schema.CodeNotFound {
			return fmt.Errorf("missing step: %v", gerr)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("list steps: %v", err)
	}
}

// testKernelCommitHooks: hooks commit with the record, or not at all; a
// scope never sees another's threads.
func testKernelCommitHooks(t *testing.T, s store.Store) {
	ctx := context.Background()
	sv := storesaver.New(s, "s1")
	if err := sv.Put(ctx, checkpoint.Checkpoint{ThreadID: "th", ID: "c1", Values: map[string]json.RawMessage{}}); err != nil {
		t.Fatal(err)
	}
	rec := checkpoint.Record{TaskID: "t1", Kind: checkpoint.KindResult, Data: json.RawMessage(`{}`)}
	ensure := func(id string) storesaver.Hook {
		return func(ctx context.Context, tx store.Tx) error { _, err := tx.Tasks().Ensure(ctx, "s1", id); return err }
	}
	failing := func(ctx context.Context, tx store.Tx) error { return fmt.Errorf("domain write refused") }
	if err := sv.PutRecordWith(ctx, "th", "c1", rec, []any{ensure("task-a"), failing}); err == nil {
		t.Fatal("failing hook committed")
	}
	if recs, _ := sv.Records(ctx, "th", "c1"); len(recs) != 0 {
		t.Fatalf("record committed without its hooks: %+v", recs)
	}
	tx(t, s, func(tx store.Tx) error {
		if _, err := tx.Tasks().Get(ctx, "s1", "task-a"); schema.CodeOf(err) != schema.CodeNotFound {
			t.Fatalf("hook write survived the rollback: %v", err)
		}
		return nil
	})
	if err := sv.PutRecordWith(ctx, "th", "c1", rec, []any{ensure("task-b")}); err != nil {
		t.Fatal(err)
	}
	if recs, _ := sv.Records(ctx, "th", "c1"); len(recs) != 1 {
		t.Fatalf("records = %+v", recs)
	}
	tx(t, s, func(tx store.Tx) error {
		_, err := tx.Tasks().Get(ctx, "s1", "task-b")
		return err
	})
	if err := sv.PutRecordWith(ctx, "th", "c1", rec, []any{"not a hook"}); err == nil {
		t.Fatal("a hook of the wrong type was accepted")
	}
	if _, err := storesaver.New(s, "s2").Get(ctx, "th", ""); err != checkpoint.ErrNotFound {
		t.Fatalf("other scope sees the thread: %v", err)
	}
}

// testKernelDeletes: DeleteThreadTree takes a thread and the ones named
// below it (and nothing that merely shares a prefix); DeleteCheckpoints
// drops chosen checkpoints with their records.
func testKernelDeletes(t *testing.T, s store.Store) {
	ctx := context.Background()
	sv := storesaver.New(s, "s1", storesaver.WithoutLeases())
	put := func(thread, id string) {
		if err := sv.Put(ctx, checkpoint.Checkpoint{ThreadID: thread, ID: id, Values: map[string]json.RawMessage{}}); err != nil {
			t.Fatal(err)
		}
	}
	for _, th := range []string{"r", "r/a", "r/a/b", "rx", "r_"} {
		put(th, "c-"+th)
	}
	if err := s.Transact(ctx, func(tx store.Tx) error { return tx.Kernel().DeleteThreadTree(ctx, "s1", "r") }); err != nil {
		t.Fatal(err)
	}
	for th, want := range map[string]bool{"r": false, "r/a": false, "r/a/b": false, "rx": true, "r_": true} {
		if _, err := sv.Get(ctx, th, ""); (err == nil) != want {
			t.Fatalf("thread %s present=%v, want %v", th, err == nil, want)
		}
	}
	for _, id := range []string{"c1", "c2", "c3"} {
		put("p", id)
	}
	if err := sv.PutRecord(ctx, "p", "c1", checkpoint.Record{TaskID: "t", Kind: checkpoint.KindResult, Data: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	if err := s.Transact(ctx, func(tx store.Tx) error { return tx.Kernel().DeleteCheckpoints(ctx, "s1", "p", []string{"c1", "c2"}) }); err != nil {
		t.Fatal(err)
	}
	cps, err := sv.List(ctx, "p", 0)
	if err != nil || len(cps) != 1 || cps[0].ID != "c3" {
		t.Fatalf("after prune: %+v %v", cps, err)
	}
	if recs, _ := sv.Records(ctx, "p", "c1"); len(recs) != 0 {
		t.Fatalf("records of a deleted checkpoint: %v", recs)
	}
}
