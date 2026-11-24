package sqlite_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/graph"
	"github.com/threads3/threads3/graph/kernelgraph"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/kernel/checkpoint"
	"github.com/threads3/threads3/kernel/checkpoint/checkpointtest"
	"github.com/threads3/threads3/kernel/checkpoint/sqlite"
)

func TestContract(t *testing.T) {
	s, err := sqlite.Open(filepath.Join(t.TempDir(), "sub", "ckpt.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	checkpointtest.Run(t, s)
}

func TestEncryptedSaverKeepsSteps(t *testing.T) {
	ctx := context.Background()
	inner, err := sqlite.Open(filepath.Join(t.TempDir(), "ckpt.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer inner.Close()
	s, err := checkpoint.Encrypted(inner, bytes.Repeat([]byte{3}, 32))
	if err != nil {
		t.Fatal(err)
	}
	sc, ok := s.(checkpoint.StepCommitter)
	if _, pr := s.(checkpoint.Pruner); !ok || !pr {
		t.Fatalf("capabilities lost: steps %v pruner %v", ok, pr)
	}
	checkpointtest.Run(t, s)
	secret := json.RawMessage(`"card 4111-1111"`)
	err = sc.PutSteps(ctx, []checkpoint.StepWrite{{ThreadID: "t", CheckpointID: "c0",
		Record: &checkpoint.Record{TaskID: "0:n:0", Kind: checkpoint.KindResult, Data: secret},
		Next:   &checkpoint.Checkpoint{ThreadID: "t", ID: "c1", Values: map[string]json.RawMessage{"msg": secret}, Appended: map[string]json.RawMessage{"log": json.RawMessage(`["4111"]`)}}}})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := inner.Get(ctx, "t", "c1")
	recs, _ := inner.Records(ctx, "t", "c0")
	if stored, _ := json.Marshal([]any{raw, recs}); strings.Contains(string(stored), "4111") {
		t.Fatalf("plaintext reached the store: %s", stored)
	}
	got, err := s.Get(ctx, "t", "c1")
	if err != nil || string(got.Values["msg"]) != string(secret) || string(got.Appended["log"]) != `["4111"]` {
		t.Fatalf("round trip: %v %+v", err, got)
	}
	if rs, err := s.Records(ctx, "t", "c0"); err != nil || len(rs) != 1 || string(rs[0].Data) != string(secret) {
		t.Fatalf("records: %v %+v", err, rs)
	}
}

func TestRecoveryAcrossReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "k.db")
	count := kernel.NewReducedChannel("count", kernel.Sum[int])
	var aRuns, bRuns atomic.Int32
	var failB atomic.Bool
	failB.Store(true)
	build := func() *kernel.Runnable {
		s, err := sqlite.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		r, err := kernel.New(count).
			AddNode("a", func(context.Context, kernel.State) (*kernel.Command, error) {
				aRuns.Add(1)
				return kernel.Update(count.Set(1)), nil
			}).
			AddNode("b", func(context.Context, kernel.State) (*kernel.Command, error) {
				bRuns.Add(1)
				if failB.Load() {
					return nil, errors.New("boom")
				}
				return kernel.Update(count.Set(10)), nil
			}).
			AddEdge(kernel.START, "a").AddEdge(kernel.START, "b").
			Compile(kernel.WithCheckpointer(s))
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	if _, err := build().Invoke(ctx, kernel.Thread("t"), kernel.Values()); err == nil {
		t.Fatal("expected failure on b")
	}
	failB.Store(false)
	res, err := build().Invoke(ctx, kernel.Thread("t"), nil)
	if err != nil || count.Get(res.State) != 11 || aRuns.Load() != 1 || bRuns.Load() != 2 {
		t.Fatalf("err=%v count=%d a=%d b=%d", err, count.Get(res.State), aRuns.Load(), bRuns.Load())
	}
}

func TestKernelGraphCrashRecoverySQLite(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "kg.db")
	var runs atomic.Int32
	var fail atomic.Bool
	fail.Store(true)
	work := func(_ context.Context, st map[string]json.RawMessage) (json.RawMessage, error) {
		var i int
		_ = json.Unmarshal(st["item"], &i)
		if i == 2 && fail.Load() {
			return nil, errors.New("item 2 failed")
		}
		runs.Add(1)
		b, _ := json.Marshal(i * 10)
		return b, nil
	}
	item := graph.New("item", "1").State("item", "").State("idx", "").State("v", "").
		Compute("w", "work", "v").StartFrom("w").OutputKey("v").Build()
	xs, _ := json.Marshal([]int{0, 1, 2, 3})
	root := graph.New("root", "1").State("input", "").State("xs", "").State("vs", "").
		Map("each", "xs", "item", "item", "idx", 1, 0, "vs").
		InitStateValue("xs", xs).StartFrom("each").OutputKey("vs").Build()
	open := func() *kernelgraph.Workflow {
		s, err := sqlite.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		wf, err := kernelgraph.Compile(root, kernelgraph.Options{
			Funcs:        map[string]graph.Func{"work": work},
			Checkpointer: s,
			Graphs:       func(string) (graph.Graph, bool) { return item, true },
		})
		if err != nil {
			t.Fatal(err)
		}
		return wf
	}
	if _, err := open().Run(ctx, "t", ""); err == nil {
		t.Fatal("expected item failure")
	}
	fail.Store(false)
	res, err := open().Continue(ctx, "t")
	if err != nil || string(res.Output) != "[0,10,20,30]" || runs.Load() != 4 {
		t.Fatalf("%+v %v runs=%d", res, err, runs.Load())
	}
}

func TestDeepRegisterDefaultStoreSQLite(t *testing.T) {
	deep.RegisterDefaultStore(func(path string) (checkpoint.Saver, func() error, error) {
		s, err := sqlite.Open(path)
		if err != nil {
			return nil, nil, err
		}
		return s, s.Close, nil
	})
	t.Cleanup(func() { deep.RegisterDefaultStore(nil) })

	ctx := context.Background()
	dir := t.TempDir()
	m := fake.Script(fake.Reply("first"), fake.Reply("second"))
	a, err := deep.New(m, deep.WithStateDir(dir), deep.WithoutGeneralPurpose())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Chat(ctx, "t", "one"); err != nil {
		t.Fatal(err)
	}
	a.Close()

	b, err := deep.New(m, deep.WithStateDir(dir), deep.WithoutGeneralPurpose())
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	res, err := b.Chat(ctx, "t", "two")
	if err != nil || len(res.Messages) != 4 || res.Text() != "second" {
		t.Fatalf("%d messages, %q, %v", len(res.Messages), res.Text(), err)
	}
}
