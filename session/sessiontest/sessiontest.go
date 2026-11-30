// Package sessiontest is the contract suite every session.Store must
// pass, and a purity check for session projections. Run it from the
// store's tests:
//
//	func TestContract(t *testing.T) {
//		sessiontest.Run(t, func(t *testing.T) session.Store { return mystore.New(t.TempDir()) })
//	}
package sessiontest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"

	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/session"
)

// Msg is a Message entry with one text block (role user or assistant).
func Msg(role schema.Role, text string) session.Entry {
	return session.Message.MustNew(schema.Message{Role: role, Content: []schema.Block{{Type: schema.BlockText, Text: text}}})
}

// Run checks the stores made by fresh (one per subtest, empty) against the
// Store contract.
func Run(t *testing.T, fresh func(t *testing.T) session.Store) {
	ctx := context.Background()
	create := func(t *testing.T, st session.Store, id string) session.Handle {
		t.Helper()
		h, err := st.Create(ctx, session.Header{ID: id, Meta: map[string]string{"k": "v"}})
		if err != nil {
			t.Fatalf("Create %q: %v", id, err)
		}
		t.Cleanup(func() { h.Close() })
		return h
	}
	appendAll := func(t *testing.T, h session.Handle, es ...session.Entry) []session.Entry {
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
		if hd.ID != "s1" || hd.Version != session.Version || hd.Created.IsZero() || hd.Meta["k"] != "v" {
			t.Fatalf("header %+v", hd)
		}
		if h.Access() != session.ReadWrite || h.Len() != 0 || h.Leaf() != "" {
			t.Fatalf("new handle: access %v len %d leaf %q", h.Access(), h.Len(), h.Leaf())
		}
		if _, err := st.Create(ctx, session.Header{ID: "s1"}); !errors.Is(err, session.ErrExists) {
			t.Fatalf("Create of an existing id: %v, want ErrExists", err)
		}
		g, err := st.Create(ctx, session.Header{})
		if err != nil || g.Header().ID == "" {
			t.Fatalf("Create with a generated id: %v %+v", err, g)
		}
		g.Close()
		if _, err := st.Open(ctx, "missing", session.ReadOnly); !errors.Is(err, session.ErrNotFound) {
			t.Fatalf("Open of a missing session: %v, want ErrNotFound", err)
		}
		if _, err := st.Stat(ctx, "missing"); !errors.Is(err, session.ErrNotFound) {
			t.Fatalf("Stat of a missing session: %v, want ErrNotFound", err)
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
		all, err := session.All(ctx, h)
		if err != nil || !sameEntries(all, out) {
			t.Fatalf("All = %v %v, want %v", ids(all), err, ids(out))
		}
		if got, _ := h.Read(ctx, 9, 0); len(got) != 0 {
			t.Fatalf("Read past the end = %v", ids(got))
		}
		m, err := session.Message.Decode(all[1])
		if err != nil || schema.Text(m.Content) != "hello" {
			t.Fatalf("decoded %+v %v", m, err)
		}
	})

	t.Run("validation", func(t *testing.T) {
		h := create(t, fresh(t), "s")
		root := appendAll(t, h, Msg(schema.RoleUser, "hi"))[0]
		bad := []struct {
			name string
			e    session.Entry
			want error
		}{
			{"unknown type", session.Entry{Type: "nope", Data: []byte(`{}`)}, session.ErrUnknownType},
			{"no data", session.Entry{Type: session.Message.Name()}, session.ErrInvalid},
			{"bad json", session.Entry{Type: session.Message.Name(), Data: []byte(`{"role":`)}, session.ErrInvalid},
			{"wrong shape", session.Entry{Type: session.Message.Name(), Data: []byte(`{"role":7}`)}, session.ErrInvalid},
			{"bad role", session.Message.MustNew(schema.Message{Role: "system"}), session.ErrInvalid},
			{"edit of a missing entry", session.ContextEdit.MustNew(session.ContextEditData{Target: "missing", Omit: true}), session.ErrInvalid},
			{"edit without content", session.ContextEdit.MustNew(session.ContextEditData{Target: root.ID}), session.ErrInvalid},
			{"compaction keeping a stranger", session.Compaction.MustNew(session.CompactionData{Summary: "s", FirstKept: "missing"}), session.ErrInvalid},
			{"turn end without a start", session.TurnEnd.MustNew(session.TurnEndData{Start: root.ID}), session.ErrInvalid},
			{"duplicate id", withID(Msg(schema.RoleUser, "x"), root.ID), session.ErrInvalid},
			{"bad id", withID(Msg(schema.RoleUser, "x"), "has space"), session.ErrInvalid},
			{"wrong parent", withParent(Msg(schema.RoleUser, "x"), "elsewhere"), session.ErrInvalid},
		}
		for _, c := range bad {
			if _, err := h.Append(ctx, c.e); !errors.Is(err, c.want) {
				t.Errorf("%s: %v, want %v", c.name, err, c.want)
			}
		}
		// a failing batch appends nothing
		if _, err := h.Append(ctx, Msg(schema.RoleUser, "ok"), session.Entry{Type: "nope", Data: []byte(`{}`)}); err == nil {
			t.Fatal("batch with an unknown entry was accepted")
		}
		if h.Len() != 1 || h.Leaf() != root.ID {
			t.Fatalf("after refused appends: len %d leaf %q", h.Len(), h.Leaf())
		}
		// own ids, explicit parent = leaf, and references within one batch
		out := appendAll(t, h, withParent(withID(Msg(schema.RoleAssistant, "a"), "mine-1"), root.ID),
			session.ContextEdit.MustNew(session.ContextEditData{Target: "mine-1", Omit: true}))
		if out[0].ID != "mine-1" || out[1].Parent != "mine-1" {
			t.Fatalf("batch %+v", out)
		}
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
		all, _ := session.All(ctx, h)
		p1, err1 := session.Path(all, a[1].ID)
		p2, err2 := session.Path(all, b.ID)
		if err1 != nil || err2 != nil || !sameIDs(p1, a[0].ID, a[1].ID) || !sameIDs(p2, a[0].ID, b.ID) {
			t.Fatalf("paths %v %v (%v %v)", ids(p1), ids(p2), err1, err2)
		}
		if err := h.SetLeaf("missing"); !errors.Is(err, session.ErrInvalid) {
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
		w, err := st.Open(ctx, "s", session.ReadWrite)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		all, err := session.All(ctx, w)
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
		if _, err := st.Open(ctx, "s", session.ReadWrite); !errors.Is(err, session.ErrAlreadyOwned) {
			t.Fatalf("second writer: %v, want ErrAlreadyOwned", err)
		}
		if err := st.Delete(ctx, "s"); !errors.Is(err, session.ErrAlreadyOwned) {
			t.Fatalf("Delete of an owned session: %v, want ErrAlreadyOwned", err)
		}
		r, err := st.Open(ctx, "s", session.ReadOnly)
		if err != nil {
			t.Fatalf("reader beside the writer: %v", err)
		}
		defer r.Close()
		if _, err := r.Append(ctx, Msg(schema.RoleUser, "x")); !errors.Is(err, session.ErrReadOnly) {
			t.Fatalf("Append on a reader: %v, want ErrReadOnly", err)
		}
		if err := h.Close(); err != nil {
			t.Fatal(err)
		}
		w, err := st.Open(ctx, "s", session.ReadWrite)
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
		if _, err := h.Append(ctx, Msg(schema.RoleUser, "x")); !errors.Is(err, session.ErrClosed) {
			t.Fatalf("Append after Close: %v", err)
		}
		if _, err := h.Read(ctx, 0, 0); !errors.Is(err, session.ErrClosed) {
			t.Fatalf("Read after Close: %v", err)
		}
		if err := h.Flush(ctx); !errors.Is(err, session.ErrClosed) {
			t.Fatalf("Flush after Close: %v", err)
		}
	})

	t.Run("freshness", func(t *testing.T) {
		st := fresh(t)
		w := create(t, st, "s")
		first := appendAll(t, w, Msg(schema.RoleUser, "q"))[0]
		r, err := st.Open(ctx, "s", session.ReadOnly)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		second := appendAll(t, w, Msg(schema.RoleAssistant, "a"))[0]
		got, err := session.All(ctx, r)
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
			t.Fatalf("Delete of a deleted session: %v", err)
		}
		if _, err := st.Open(ctx, "a", session.ReadOnly); !errors.Is(err, session.ErrNotFound) {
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
		all, err := session.All(ctx, h)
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
		f, err := session.Fork(ctx, st, src, out[1].ID, session.Header{ID: "child"})
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		hd := f.Header()
		if hd.Parent != "src" || hd.ForkedAt != out[1].ID {
			t.Fatalf("fork header %+v", hd)
		}
		got, err := session.All(ctx, f)
		if err != nil || !sameIDs(got, out[0].ID, out[1].ID) || !bytes.Equal(got[1].Data, out[1].Data) {
			t.Fatalf("fork entries %v (%v)", ids(got), err)
		}
	})
}

// Projection checks p against es: folding is deterministic, folding more
// entries never changes a view computed earlier (Fold does not modify the
// view it is given), and entries are not modified. equal compares views
// (nil: reflect.DeepEqual).
func Projection[V any](t *testing.T, p session.Projection[V], es []session.Entry, equal func(a, b V) bool) {
	t.Helper()
	if equal == nil {
		equal = func(a, b V) bool { return reflect.DeepEqual(a, b) }
	}
	before := make([][]byte, len(es))
	for i, e := range es {
		before[i] = bytes.Clone(e.Data)
	}
	full, err := session.Project(p, es)
	if err != nil {
		t.Fatalf("projection: %v", err)
	}
	again, err := session.Project(p, es)
	if err != nil || !equal(full, again) {
		t.Fatalf("projection is not deterministic: %v", err)
	}
	for k := range len(es) + 1 {
		prefix, err := session.Project(p, es[:k])
		if err != nil {
			t.Fatalf("projection of %d entries: %v", k, err)
		}
		cont, err := session.ProjectFrom(p, prefix, es[k:])
		if err != nil || !equal(cont, full) {
			t.Fatalf("continuing from the view of %d entries differs from the full fold (%v)", k, err)
		}
		fresh, _ := session.Project(p, es[:k])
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

func withID(e session.Entry, id string) session.Entry         { e.ID = id; return e }
func withParent(e session.Entry, parent string) session.Entry { e.Parent = parent; return e }

func ids(es []session.Entry) []string {
	out := make([]string, len(es))
	for i, e := range es {
		out[i] = e.ID
	}
	return out
}

func sameIDs(es []session.Entry, want ...string) bool { return reflect.DeepEqual(ids(es), want) }

func sameEntries(a, b []session.Entry) bool {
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
