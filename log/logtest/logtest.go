// Package logtest is the contract suite every log.Store must
// pass, and a purity check for log projections. Run it from the
// store's tests:
//
//	func TestContract(t *testing.T) {
//		logtest.Run(t, func(t *testing.T) log.Store { return mystore.New(t.TempDir()) })
//	}
package logtest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"

	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

// Msg is a Message entry with one text block (role user or assistant).
func Msg(role schema.Role, text string) log.Entry {
	return log.Message.MustNew(schema.Message{Role: role, Content: []schema.Block{{Type: schema.BlockText, Text: text}}})
}

// Run checks the stores made by fresh (one per subtest, empty) against the
// Store contract.
func Run(t *testing.T, fresh func(t *testing.T) log.Store) {
	ctx := context.Background()
	create := func(t *testing.T, st log.Store, id string) log.Handle {
		t.Helper()
		h, err := st.Create(ctx, log.Header{ID: id, Meta: map[string]string{"k": "v"}})
		if err != nil {
			t.Fatalf("Create %q: %v", id, err)
		}
		t.Cleanup(func() { h.Close() })
		return h
	}
	appendAll := func(t *testing.T, h log.Handle, es ...log.Entry) []log.Entry {
		t.Helper()
		out, err := h.Append(ctx, es...)
		if err != nil {
			t.Fatalf("Append: %v", err)
		}
		return out
	}

	t.Run("create", func(t *testing.T) {
		st := fresh(t)
		h := create(t, st, "s1")
		hd := h.Header()
		if hd.ID != "s1" || hd.Version != log.Version || hd.Created.IsZero() || hd.Meta["k"] != "v" {
			t.Fatalf("header %+v", hd)
		}
		if h.Access() != log.ReadWrite || h.Len() != 0 || h.Leaf() != "" {
			t.Fatalf("new handle: access %v len %d leaf %q", h.Access(), h.Len(), h.Leaf())
		}
		if _, err := st.Create(ctx, log.Header{ID: "s1"}); !errors.Is(err, log.ErrExists) {
			t.Fatalf("Create of an existing id: %v, want ErrExists", err)
		}
		g, err := st.Create(ctx, log.Header{})
		if err != nil || g.Header().ID == "" {
			t.Fatalf("Create with a generated id: %v %+v", err, g)
		}
		g.Close()
		if _, err := st.Open(ctx, "missing", log.ReadOnly); !errors.Is(err, log.ErrNotFound) {
			t.Fatalf("Open of a missing log: %v, want ErrNotFound", err)
		}
		if _, err := st.Stat(ctx, "missing"); !errors.Is(err, log.ErrNotFound) {
			t.Fatalf("Stat of a missing log: %v, want ErrNotFound", err)
		}
	})

	t.Run("append_read", func(t *testing.T) {
		h := create(t, fresh(t), "s")
		out := appendAll(t, h, Msg(schema.RoleUser, "hi"), Msg(schema.RoleAssistant, "hello"))
		more := appendAll(t, h, Msg(schema.RoleUser, "again"))
		out = append(out, more...)
		for i, e := range out {
			if e.ID == "" || e.Seq != int64(i) || e.Time.IsZero() {
				t.Fatalf("entry %d: %+v", i, e)
			}
			if want := ""; i > 0 {
				want = out[i-1].ID
				if e.Parent != want {
					t.Fatalf("entry %d parent %q, want %q", i, e.Parent, want)
				}
			} else if e.Parent != want {
				t.Fatalf("root parent %q", e.Parent)
			}
		}
		if h.Leaf() != out[2].ID || h.Len() != 3 {
			t.Fatalf("leaf %q len %d", h.Leaf(), h.Len())
		}
		got, err := h.Read(ctx, 1, 1)
		if err != nil || len(got) != 1 || got[0].ID != out[1].ID {
			t.Fatalf("Read(1, 1) = %v %v", ids(got), err)
		}
		all, err := log.All(ctx, h)
		if err != nil || !sameEntries(all, out) {
			t.Fatalf("All = %v %v, want %v", ids(all), err, ids(out))
		}
		if got, _ := h.Read(ctx, 9, 0); len(got) != 0 {
			t.Fatalf("Read past the end = %v", ids(got))
		}
		m, err := log.Message.Decode(all[1])
		if err != nil || schema.Text(m.Content) != "hello" {
			t.Fatalf("decoded %+v %v", m, err)
		}
	})

	t.Run("validation", func(t *testing.T) {
		h := create(t, fresh(t), "s")
		root := appendAll(t, h, Msg(schema.RoleUser, "hi"))[0]
		bad := []struct {
			name string
			e    log.Entry
			want error
		}{
			{"unknown type", log.Entry{Type: "nope", Data: []byte(`{}`)}, log.ErrUnknownType},
			{"no data", log.Entry{Type: log.Message.Name()}, log.ErrInvalid},
			{"bad json", log.Entry{Type: log.Message.Name(), Data: []byte(`{"role":`)}, log.ErrInvalid},
			{"wrong shape", log.Entry{Type: log.Message.Name(), Data: []byte(`{"role":7}`)}, log.ErrInvalid},
			{"bad role", log.Message.MustNew(schema.Message{Role: "system"}), log.ErrInvalid},
			{"edit of a missing entry", log.ContextEdit.MustNew(log.ContextEditData{Target: "missing", Omit: true}), log.ErrInvalid},
			{"edit without content", log.ContextEdit.MustNew(log.ContextEditData{Target: root.ID}), log.ErrInvalid},
			{"compaction keeping a stranger", log.Compaction.MustNew(log.CompactionData{Summary: "s", FirstKept: "missing"}), log.ErrInvalid},
			{"turn end without a start", log.TurnEnd.MustNew(log.TurnEndData{Start: root.ID}), log.ErrInvalid},
			{"duplicate id", withID(Msg(schema.RoleUser, "x"), root.ID), log.ErrInvalid},
			{"bad id", withID(Msg(schema.RoleUser, "x"), "has space"), log.ErrInvalid},
			{"wrong parent", withParent(Msg(schema.RoleUser, "x"), "elsewhere"), log.ErrInvalid},
			{"step without an outcome", log.Step.MustNew(log.StepData{Key: "step#1"}), log.ErrInvalid},
			{"step with both outcomes", log.Step.MustNew(log.StepData{Key: "step#1", Result: json.RawMessage(`1`), Error: &log.ErrorData{Type: "x", Message: "x"}}), log.ErrInvalid},
			{"resume without an await", log.Resume.MustNew(log.ResumeData{Key: "missing", Value: json.RawMessage(`1`)}), log.ErrInvalid},
			{"effect finish without a start", log.Effect.MustNew(log.EffectData{Key: "missing", Phase: log.EffectPhaseFinished, Result: json.RawMessage(`1`)}), log.ErrInvalid},
			{"reconcile without an effect", log.Reconcile.MustNew(log.ReconcileData{Key: "missing", Verdict: log.ReconcileRerun}), log.ErrInvalid},
			{"bad effect phase", log.Effect.MustNew(log.EffectData{Key: "e", Phase: "maybe"}), log.ErrInvalid},
			{"go without a key", log.Go.MustNew(log.GoData{}), log.ErrInvalid},
			{"version outside its range", log.VersionChange.MustNew(log.VersionData{ChangeID: "c", Min: 1, Max: 2, Version: 3}), log.ErrInvalid},
			{"snapshot without state", log.Snapshot.MustNew(log.SnapshotData{Commit: 1}), log.ErrInvalid},
			{"snapshot with a negative commit", log.Snapshot.MustNew(log.SnapshotData{Commit: -1, State: json.RawMessage(`{}`)}), log.ErrInvalid},
		}
		for _, c := range bad {
			if _, err := h.Append(ctx, c.e); !errors.Is(err, c.want) {
				t.Errorf("%s: %v, want %v", c.name, err, c.want)
			}
		}
		// a failing batch appends nothing
		if _, err := h.Append(ctx, Msg(schema.RoleUser, "ok"), log.Entry{Type: "nope", Data: []byte(`{}`)}); err == nil {
			t.Fatal("batch with an unknown entry was accepted")
		}
		if h.Len() != 1 || h.Leaf() != root.ID {
			t.Fatalf("after refused appends: len %d leaf %q", h.Len(), h.Leaf())
		}
		// own ids, explicit parent = leaf, and references within one batch
		out := appendAll(t, h, withParent(withID(Msg(schema.RoleAssistant, "a"), "mine-1"), root.ID),
			log.ContextEdit.MustNew(log.ContextEditData{Target: "mine-1", Omit: true}))
		if out[0].ID != "mine-1" || out[1].Parent != "mine-1" {
			t.Fatalf("batch %+v", out)
		}
	})

	t.Run("execution_refs", func(t *testing.T) {
		h := create(t, fresh(t), "s")
		appendAll(t, h,
			log.Await.MustNew(log.AwaitData{Key: "approval", Prompt: json.RawMessage(`{"question":"ok?"}`)}),
			log.Resume.MustNew(log.ResumeData{Key: "approval", Value: json.RawMessage(`true`)}),
		)
		if _, err := h.Append(ctx, log.Resume.MustNew(log.ResumeData{Key: "approval", Value: json.RawMessage(`true`)})); !errors.Is(err, log.ErrInvalid) {
			t.Fatalf("second resume: %v, want ErrInvalid", err)
		}
		if _, err := h.Append(ctx, log.Await.MustNew(log.AwaitData{Key: "approval"})); !errors.Is(err, log.ErrInvalid) {
			t.Fatalf("duplicate await: %v, want ErrInvalid", err)
		}

		appendAll(t, h,
			log.Effect.MustNew(log.EffectData{Key: "charge", Phase: log.EffectPhaseStarted, Info: json.RawMessage(`{"amount":10}`)}),
			log.Effect.MustNew(log.EffectData{Key: "charge", Phase: log.EffectPhaseFinished, Result: json.RawMessage(`{"id":"ch_1"}`)}),
		)
		if _, err := h.Append(ctx, log.Effect.MustNew(log.EffectData{Key: "charge", Phase: log.EffectPhaseFinished, Result: json.RawMessage(`{"id":"ch_2"}`)})); !errors.Is(err, log.ErrInvalid) {
			t.Fatalf("second effect finish: %v, want ErrInvalid", err)
		}
		if _, err := h.Append(ctx, log.Reconcile.MustNew(log.ReconcileData{Key: "charge", Verdict: log.ReconcileApplied})); !errors.Is(err, log.ErrInvalid) {
			t.Fatalf("reconcile of a finished effect: %v, want ErrInvalid", err)
		}

		appendAll(t, h,
			log.Effect.MustNew(log.EffectData{Key: "mail", Phase: log.EffectPhaseStarted, Info: json.RawMessage(`{"to":"team"}`)}),
			log.Reconcile.MustNew(log.ReconcileData{Key: "mail", Verdict: log.ReconcileRerun, Note: "not in the outbox"}),
		)
		if _, err := h.Append(ctx, log.Reconcile.MustNew(log.ReconcileData{Key: "mail", Verdict: log.ReconcileApplied})); !errors.Is(err, log.ErrInvalid) {
			t.Fatalf("second reconcile: %v, want ErrInvalid", err)
		}
		if _, err := h.Append(ctx, log.Effect.MustNew(log.EffectData{Key: "mail", Phase: log.EffectPhaseFinished, Result: json.RawMessage(`true`)})); !errors.Is(err, log.ErrInvalid) {
			t.Fatalf("finish after reconcile without a new start: %v, want ErrInvalid", err)
		}
		appendAll(t, h,
			log.Effect.MustNew(log.EffectData{Key: "mail", Phase: log.EffectPhaseStarted}),
			log.Effect.MustNew(log.EffectData{Key: "mail", Phase: log.EffectPhaseFinished, Result: json.RawMessage(`true`)}),
		)

		appendAll(t, h,
			log.Go.MustNew(log.GoData{Key: "worker#1"}),
			log.Step.MustNew(log.StepData{Key: "work#1", Result: json.RawMessage(`{"answer":42}`)}),
			log.Child.MustNew(log.ChildData{Key: "child#1", Thread: "child-thread"}),
			log.VersionChange.MustNew(log.VersionData{ChangeID: "new-loop", Min: 1, Max: 2, Version: 2}),
			log.Snapshot.MustNew(log.SnapshotData{Commit: 16, State: json.RawMessage(`{"next":"work#2"}`)}),
		)
	})

	t.Run("branching", func(t *testing.T) {
		h := create(t, fresh(t), "s")
		a := appendAll(t, h, Msg(schema.RoleUser, "q"), Msg(schema.RoleAssistant, "a1"))
		if err := h.SetLeaf(a[0].ID); err != nil {
			t.Fatal(err)
		}
		b := appendAll(t, h, Msg(schema.RoleAssistant, "a2"))[0]
		if b.Parent != a[0].ID || h.Leaf() != b.ID {
			t.Fatalf("branch parent %q leaf %q", b.Parent, h.Leaf())
		}
		all, _ := log.All(ctx, h)
		p1, err1 := log.Path(all, a[1].ID)
		p2, err2 := log.Path(all, b.ID)
		if err1 != nil || err2 != nil || !sameIDs(p1, a[0].ID, a[1].ID) || !sameIDs(p2, a[0].ID, b.ID) {
			t.Fatalf("paths %v %v (%v %v)", ids(p1), ids(p2), err1, err2)
		}
		if err := h.SetLeaf("missing"); !errors.Is(err, log.ErrInvalid) {
			t.Fatalf("SetLeaf(missing) = %v", err)
		}
		if err := h.SetLeaf(""); err != nil {
			t.Fatal(err)
		}
		if r := appendAll(t, h, Msg(schema.RoleUser, "new root"))[0]; r.Parent != "" {
			t.Fatalf("new root has parent %q", r.Parent)
		}
	})

	t.Run("reopen", func(t *testing.T) {
		st := fresh(t)
		h := create(t, st, "s")
		out := appendAll(t, h, Msg(schema.RoleUser, "q"), Msg(schema.RoleAssistant, "a"))
		if err := h.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		if err := h.Close(); err != nil {
			t.Fatal(err)
		}
		w, err := st.Open(ctx, "s", log.ReadWrite)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		all, err := log.All(ctx, w)
		if err != nil || !sameEntries(all, out) || w.Leaf() != out[1].ID {
			t.Fatalf("reopened: %v leaf %q (%v), want %v", ids(all), w.Leaf(), err, ids(out))
		}
		if w.Header().Meta["k"] != "v" {
			t.Fatalf("reopened header %+v", w.Header())
		}
		next := appendAll(t, w, Msg(schema.RoleUser, "q2"))[0]
		if next.Seq != 2 || next.Parent != out[1].ID {
			t.Fatalf("appended after reopen: %+v", next)
		}
	})

	t.Run("ownership", func(t *testing.T) {
		st := fresh(t)
		h := create(t, st, "s")
		if _, err := st.Open(ctx, "s", log.ReadWrite); !errors.Is(err, log.ErrAlreadyOwned) {
			t.Fatalf("second writer: %v, want ErrAlreadyOwned", err)
		}
		if err := st.Delete(ctx, "s"); !errors.Is(err, log.ErrAlreadyOwned) {
			t.Fatalf("Delete of an owned log: %v, want ErrAlreadyOwned", err)
		}
		r, err := st.Open(ctx, "s", log.ReadOnly)
		if err != nil {
			t.Fatalf("reader beside the writer: %v", err)
		}
		defer r.Close()
		if _, err := r.Append(ctx, Msg(schema.RoleUser, "x")); !errors.Is(err, log.ErrReadOnly) {
			t.Fatalf("Append on a reader: %v, want ErrReadOnly", err)
		}
		if err := h.Close(); err != nil {
			t.Fatal(err)
		}
		w, err := st.Open(ctx, "s", log.ReadWrite)
		if err != nil {
			t.Fatalf("writer after Close: %v", err)
		}
		w.Close()
	})

	t.Run("closed", func(t *testing.T) {
		h := create(t, fresh(t), "s")
		if err := h.Close(); err != nil {
			t.Fatal(err)
		}
		if err := h.Close(); err != nil {
			t.Fatalf("second Close: %v", err)
		}
		if _, err := h.Append(ctx, Msg(schema.RoleUser, "x")); !errors.Is(err, log.ErrClosed) {
			t.Fatalf("Append after Close: %v", err)
		}
		if _, err := h.Read(ctx, 0, 0); !errors.Is(err, log.ErrClosed) {
			t.Fatalf("Read after Close: %v", err)
		}
		if err := h.Flush(ctx); !errors.Is(err, log.ErrClosed) {
			t.Fatalf("Flush after Close: %v", err)
		}
	})

	t.Run("freshness", func(t *testing.T) {
		st := fresh(t)
		w := create(t, st, "s")
		first := appendAll(t, w, Msg(schema.RoleUser, "q"))[0]
		r, err := st.Open(ctx, "s", log.ReadOnly)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		second := appendAll(t, w, Msg(schema.RoleAssistant, "a"))[0]
		got, err := log.All(ctx, r)
		if err != nil || !sameIDs(got, first.ID, second.ID) {
			t.Fatalf("reader sees %v (%v), want both entries", ids(got), err)
		}
		if r.Leaf() != second.ID {
			t.Fatalf("reader leaf %q, want %q", r.Leaf(), second.ID)
		}
	})

	t.Run("stat_list_delete", func(t *testing.T) {
		st := fresh(t)
		a := create(t, st, "a")
		appendAll(t, a, Msg(schema.RoleUser, "1"), Msg(schema.RoleUser, "2"))
		a.Close()
		b := create(t, st, "b")
		b.Close()
		info, err := st.Stat(ctx, "a")
		if err != nil || info.Entries != 2 || info.Header.ID != "a" || info.Updated.IsZero() {
			t.Fatalf("Stat = %+v %v", info, err)
		}
		list, err := st.List(ctx)
		if err != nil || len(list) != 2 {
			t.Fatalf("List = %+v %v", list, err)
		}
		if err := st.Delete(ctx, "a"); err != nil {
			t.Fatal(err)
		}
		if err := st.Delete(ctx, "a"); err != nil {
			t.Fatalf("Delete of a deleted log: %v", err)
		}
		if _, err := st.Open(ctx, "a", log.ReadOnly); !errors.Is(err, log.ErrNotFound) {
			t.Fatalf("Open after Delete: %v", err)
		}
		if list, _ := st.List(ctx); len(list) != 1 || list[0].Header.ID != "b" {
			t.Fatalf("List after Delete = %+v", list)
		}
	})

	t.Run("concurrent_appends", func(t *testing.T) {
		h := create(t, fresh(t), "s")
		var wg sync.WaitGroup
		for g := range 8 {
			wg.Go(func() {
				for i := range 20 {
					if _, err := h.Append(ctx, Msg(schema.RoleUser, fmt.Sprintf("%d-%d", g, i))); err != nil {
						t.Error(err)
						return
					}
				}
			})
		}
		wg.Wait()
		all, err := log.All(ctx, h)
		if err != nil || len(all) != 160 {
			t.Fatalf("%d entries (%v), want 160", len(all), err)
		}
		seen := map[string]bool{}
		for i, e := range all {
			if e.Seq != int64(i) || seen[e.ID] || (i > 0 && e.Parent != all[i-1].ID) {
				t.Fatalf("entry %d: %+v", i, e)
			}
			seen[e.ID] = true
		}
	})

	t.Run("fork", func(t *testing.T) {
		st := fresh(t)
		src := create(t, st, "src")
		out := appendAll(t, src, Msg(schema.RoleUser, "q"), Msg(schema.RoleAssistant, "a"), Msg(schema.RoleUser, "q2"))
		f, err := log.Fork(ctx, st, src, out[1].ID, log.Header{ID: "child"})
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		hd := f.Header()
		if hd.Parent != "src" || hd.ForkedAt != out[1].ID {
			t.Fatalf("fork header %+v", hd)
		}
		got, err := log.All(ctx, f)
		if err != nil || !sameIDs(got, out[0].ID, out[1].ID) || !bytes.Equal(got[1].Data, out[1].Data) {
			t.Fatalf("fork entries %v (%v)", ids(got), err)
		}
	})
}

// Projection checks p against es: folding is deterministic, folding more
// entries never changes a view computed earlier (Fold does not modify the
// view it is given), and entries are not modified. equal compares views
// (nil: reflect.DeepEqual).
func Projection[V any](t *testing.T, p log.Projection[V], es []log.Entry, equal func(a, b V) bool) {
	t.Helper()
	if equal == nil {
		equal = func(a, b V) bool { return reflect.DeepEqual(a, b) }
	}
	before := make([][]byte, len(es))
	for i, e := range es {
		before[i] = bytes.Clone(e.Data)
	}
	full, err := log.Project(p, es)
	if err != nil {
		t.Fatalf("projection: %v", err)
	}
	again, err := log.Project(p, es)
	if err != nil || !equal(full, again) {
		t.Fatalf("projection is not deterministic: %v", err)
	}
	for k := range len(es) + 1 {
		prefix, err := log.Project(p, es[:k])
		if err != nil {
			t.Fatalf("projection of %d entries: %v", k, err)
		}
		cont, err := log.ProjectFrom(p, prefix, es[k:])
		if err != nil || !equal(cont, full) {
			t.Fatalf("continuing from the view of %d entries differs from the full fold (%v)", k, err)
		}
		fresh, _ := log.Project(p, es[:k])
		if !equal(prefix, fresh) {
			t.Fatalf("folding more entries changed the view of the first %d: Fold modifies the view it is given", k)
		}
	}
	for i, e := range es {
		if !bytes.Equal(e.Data, before[i]) {
			t.Fatalf("entry %d (%s) was modified by the projection", i, e.ID)
		}
	}
}

func withID(e log.Entry, id string) log.Entry         { e.ID = id; return e }
func withParent(e log.Entry, parent string) log.Entry { e.Parent = parent; return e }

func ids(es []log.Entry) []string {
	out := make([]string, len(es))
	for i, e := range es {
		out[i] = e.ID
	}
	return out
}

func sameIDs(es []log.Entry, want ...string) bool { return reflect.DeepEqual(ids(es), want) }

func sameEntries(a, b []log.Entry) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		x, y := a[i], b[i]
		if x.ID != y.ID || x.Parent != y.Parent || x.Seq != y.Seq || x.Type != y.Type || !x.Time.Equal(y.Time) || !bytes.Equal(x.Data, y.Data) {
			return false
		}
	}
	return true
}
