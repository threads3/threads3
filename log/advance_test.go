package log_test

import (
	"context"
	"testing"

	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/log/logtest"
	"github.com/threads3/threads3/schema"
)

// countProj counts message entries and sums their text length.
type countProj struct {
	Count, Bytes int
}

func messages() log.Projection[countProj] {
	return log.Fold[countProj]{
		Step: func(v countProj, e log.Entry) (countProj, error) {
			if e.Type == log.Message.Name() {
				v.Count++
				v.Bytes += len(e.Data)
			}
			return v, nil
		},
	}
}

func TestAdvanceIncremental(t *testing.T) {
	ctx := context.Background()
	st := log.NewMemory()
	h, err := st.Create(ctx, log.Header{ID: "s"})
	if err != nil {
		t.Fatal(err)
	}
	p := messages()
	var tr log.Tracked[countProj]
	// grow in stages; incremental must equal from-scratch every time
	for stage := 0; stage < 4; stage++ {
		for i := 0; i < 3; i++ {
			if _, err := h.Append(ctx, logtest.Msg(schema.RoleUser, "hello there")); err != nil {
				t.Fatal(err)
			}
		}
		tr, err = log.AdvanceSession(ctx, h, p, tr)
		if err != nil {
			t.Fatal(err)
		}
		es, _ := log.All(ctx, h)
		path, _ := log.Path(es, h.Leaf())
		fresh, err := log.Project(p, path)
		if err != nil {
			t.Fatal(err)
		}
		if tr.View != fresh {
			t.Fatalf("stage %d: incremental %+v != fresh %+v", stage, tr.View, fresh)
		}
	}
	if tr.View.Count != 12 {
		t.Fatalf("count %d, want 12", tr.View.Count)
	}
	// a no-op advance changes nothing
	again, err := log.AdvanceSession(ctx, h, p, tr)
	if err != nil || again != tr {
		t.Fatalf("no-op advance: %+v vs %+v (%v)", again, tr, err)
	}
}

func TestAdvanceDivergenceRebuilds(t *testing.T) {
	ctx := context.Background()
	st := log.NewMemory()
	h, err := st.Create(ctx, log.Header{ID: "s"})
	if err != nil {
		t.Fatal(err)
	}
	p := messages()
	long := logtest.Msg(schema.RoleUser, "a much longer message body")
	short := logtest.Msg(schema.RoleUser, "hi")
	out1, err := h.Append(ctx, long)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Append(ctx, long); err != nil {
		t.Fatal(err)
	}
	tr, err := log.AdvanceSession(ctx, h, p, log.Tracked[countProj]{})
	if err != nil {
		t.Fatal(err)
	}
	caughtUp := tr.View
	// rewind the leaf before the second message and write a shorter one:
	// the branch diverged from the cursor (the abandoned second message)
	if err := h.SetLeaf(out1[0].ID); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Append(ctx, short); err != nil {
		t.Fatal(err)
	}
	tr, err = log.AdvanceSession(ctx, h, p, tr)
	if err != nil {
		t.Fatal(err)
	}
	if tr.View == caughtUp {
		t.Fatal("divergence not detected: view unchanged")
	}
	// the rebuilt view covers exactly the two messages of the new branch
	want := countProj{Count: 2, Bytes: len(long.Data) + len(short.Data)}
	if tr.View != want {
		t.Fatalf("rebuilt %+v, want %+v", tr.View, want)
	}
}

// Entries hidden by the view rules (omitted edits) still reach
// projections: projections are over the raw branch, view rules are a
// separate layer.
func TestAdvanceSeesRawBranch(t *testing.T) {
	ctx := context.Background()
	st := log.NewMemory()
	h, err := st.Create(ctx, log.Header{ID: "s"})
	if err != nil {
		t.Fatal(err)
	}
	out, err := h.Append(ctx, logtest.Msg(schema.RoleUser, "x"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Append(ctx, log.ContextEdit.MustNew(log.ContextEditData{Target: out[0].ID, Omit: true})); err != nil {
		t.Fatal(err)
	}
	tr, err := log.AdvanceSession(ctx, h, messages(), log.Tracked[countProj]{})
	if err != nil {
		t.Fatal(err)
	}
	if tr.View.Count != 1 {
		t.Fatalf("projection saw %d messages, want the raw 1 (omits are a view rule)", tr.View.Count)
	}
}
