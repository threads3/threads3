package agentkit_test

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/kernel/checkpoint/storesaver"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// Each model and tool step is projected in the step's own transaction:
// rows written by the projection exist exactly when the step is recorded.
func TestCommitProjectsStepsAtomically(t *testing.T) {
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	var fail atomic.Bool
	fail.Store(true)
	var steps []string
	look := tool.Func(tool.Spec{Name: "look", Version: "1", Effect: tool.EffectReadOnly, Description: "look"},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("seen", false), nil })
	m := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"c1", "look", `{}`}), text("done")}})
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
	if err != nil || res.Text() != "done" {
		t.Fatalf("%q %v", res.Text(), err)
	}
	if len(steps) != 3 || steps[0] != "model" || steps[1] != "tools" || steps[2] != "model" {
		t.Fatalf("projected steps %v", steps)
	}
	var n int
	st.Transact(ctx, func(tx store.Tx) error {
		recs, err := tx.Kernel().KVList(ctx, "proj", "steps", store.KVListQuery{})
		n = len(recs)
		return err
	})
	if n != 3 {
		t.Fatalf("projected rows %d", n)
	}
}
