package migrate

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/flow"
	"github.com/threads3/threads3/kernel/checkpoint"
	"github.com/threads3/threads3/log"
)

type migState struct {
	Value string   `json:"value"`
	Seen  []string `json:"seen" reduce:"append"`
}

func TestCheckpointMigrationSeedsCompletedFlowThread(t *testing.T) {
	ctx := context.Background()
	saver := checkpoint.NewMemory()
	cp := checkpoint.Checkpoint{ThreadID: "done", ID: "cp1", CreatedAt: time.Now(),
		Values: map[string]json.RawMessage{"value": json.RawMessage(`"x"`), "seen": json.RawMessage(`["input"]`)}}
	if err := saver.Put(ctx, cp); err != nil {
		t.Fatal(err)
	}
	dst := log.NewMemory()
	rep, err := MigrateCheckpoints(ctx, saver, dst, CheckpointOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Threads) != 1 || rep.Threads[0].Status != "migrated" {
		t.Fatalf("report = %+v", rep)
	}
	rep, err = MigrateCheckpoints(ctx, saver, dst, CheckpointOptions{})
	if err != nil || len(rep.Threads) != 1 || rep.Threads[0].Status != "already" {
		t.Fatalf("idempotent report = %+v %v", rep, err)
	}

	runs := 0
	g := flow.NewStateGraph[migState]().AddNode("work", func(_ context.Context, s migState) (migState, error) {
		runs++
		return migState{Seen: []string{"work"}}, nil
	}).AddEdge(flow.START, "work")
	r, err := g.Compile()
	if err != nil {
		t.Fatal(err)
	}
	res, err := r.Invoke(ctx, dst, "done", nil)
	if err != nil || res.Status != durable.StatusDone {
		t.Fatalf("%+v %v", res, err)
	}
	if res.Out.Value != "x" || len(res.Out.Seen) != 1 || res.Out.Seen[0] != "input" || runs != 0 {
		t.Fatalf("out = %+v runs=%d", res.Out, runs)
	}
}

func TestCheckpointMigrationDeltaAndInFlightPending(t *testing.T) {
	ctx := context.Background()
	saver := checkpoint.NewMemory()
	base := checkpoint.Checkpoint{ThreadID: "live", ID: "cp1", Values: map[string]json.RawMessage{
		"value": json.RawMessage(`"base"`), "seen": json.RawMessage(`["a"]`),
	}}
	if err := saver.Put(ctx, base); err != nil {
		t.Fatal(err)
	}
	delta := checkpoint.Checkpoint{ThreadID: "live", ID: "cp2", ParentID: "cp1", Base: "cp1",
		Values:   map[string]json.RawMessage{"value": json.RawMessage(`"new"`)},
		Same:     []string{},
		Appended: map[string]json.RawMessage{"seen": json.RawMessage(`["b"]`)},
		Next:     []checkpoint.Task{{ID: "1:work:0", Node: "work", Writes: []checkpoint.Write{{Channel: "value", Value: json.RawMessage(`"overlay"`)}}}},
	}
	if err := saver.Put(ctx, delta); err != nil {
		t.Fatal(err)
	}
	dst := log.NewMemory()
	rep, err := MigrateCheckpoints(ctx, saver, dst, CheckpointOptions{})
	if err != nil || len(rep.Threads) != 1 || rep.Threads[0].Status != "skipped" {
		t.Fatalf("skip report = %+v %v", rep, err)
	}
	rep, err = MigrateCheckpoints(ctx, saver, dst, CheckpointOptions{InFlight: true})
	if err != nil || len(rep.Threads) != 1 || rep.Threads[0].Status != "migrated" {
		t.Fatalf("report = %+v %v", rep, err)
	}

	seenValue := ""
	g := flow.NewStateGraph[migState]().AddNode("work", func(_ context.Context, s migState) (migState, error) {
		seenValue = s.Value
		return migState{Seen: []string{"work"}}, nil
	}).AddEdge(flow.START, "work")
	r, err := g.Compile()
	if err == nil {
		// START need not be reachable for a migrated pending task, but the graph
		// still requires one entry edge.
	}
	if err != nil {
		t.Fatal(err)
	}
	res, err := r.Invoke(ctx, dst, "live", nil)
	if err != nil || res.Status != durable.StatusDone {
		t.Fatalf("%+v %v", res, err)
	}
	want := []string{"a", "b", "work"}
	if res.Out.Value != "new" || seenValue != "overlay" || len(res.Out.Seen) != len(want) {
		t.Fatalf("out = %+v seenValue=%q", res.Out, seenValue)
	}
	for i := range want {
		if res.Out.Seen[i] != want[i] {
			t.Fatalf("out = %+v seenValue=%q", res.Out, seenValue)
		}
	}
}

func TestEncryptedCheckpointRequiresDecryptingSaver(t *testing.T) {
	ctx := context.Background()
	inner := checkpoint.NewMemory()
	encrypted, err := checkpoint.Encrypted(inner, bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	cp := checkpoint.Checkpoint{ThreadID: "enc", ID: "cp1", Values: map[string]json.RawMessage{"value": json.RawMessage(`"x"`)}}
	if err := encrypted.Put(ctx, cp); err != nil {
		t.Fatal(err)
	}
	rep, err := MigrateCheckpoints(ctx, inner, log.NewMemory(), CheckpointOptions{})
	if err != nil || len(rep.Threads) != 1 || rep.Threads[0].Status != "skipped" {
		t.Fatalf("raw report = %+v %v", rep, err)
	}
	dst := log.NewMemory()
	rep, err = MigrateCheckpoints(ctx, encrypted, dst, CheckpointOptions{Threads: []string{"enc"}})
	if err != nil || len(rep.Threads) != 1 || rep.Threads[0].Status != "migrated" {
		t.Fatalf("encrypted report = %+v %v", rep, err)
	}
	stored, err := encrypted.Get(ctx, "enc", "")
	if err != nil {
		t.Fatal(err)
	}
	values, err := ResolveCheckpoint(ctx, encrypted, stored)
	if err != nil || string(values["value"]) != `"x"` {
		t.Fatalf("values = %q %v", values["value"], err)
	}
}

func TestMigrateJSONLPublishesV2(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	sdir := filepath.Join(dir, "one")
	if err := os.MkdirAll(sdir, 0o755); err != nil {
		t.Fatal(err)
	}
	header := map[string]any{"type": "session", "id": "one", "version": 1, "created": time.Now().UTC()}
	raw, _ := json.Marshal(header)
	if err := os.WriteFile(filepath.Join(sdir, "session.v1.jsonl"), append(raw, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	rep, err := MigrateJSONL(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Logs != 1 || len(rep.Migrated) != 1 || rep.Migrated[0] != "one" {
		t.Fatalf("report = %+v", rep)
	}
	if _, err := os.Stat(filepath.Join(sdir, "session.v2.jsonl")); err != nil {
		t.Fatal(err)
	}
	rep, err = MigrateJSONL(ctx, dir)
	if err != nil || len(rep.Migrated) != 0 {
		t.Fatalf("second report = %+v %v", rep, err)
	}
}

func TestSeedFlowThreadRetriesEmptyMigrationTarget(t *testing.T) {
	ctx := context.Background()
	dst := log.NewMemory()
	meta := map[string]string{"threads3.migration/source": "kernel-checkpoint", "threads3.migration/thread": "src"}
	h, err := dst.Create(ctx, log.Header{ID: "dst", Meta: meta})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	created, err := SeedFlowThread(ctx, dst, "dst", "src", map[string]json.RawMessage{"value": json.RawMessage(`"x"`)}, nil)
	if err != nil || !created {
		t.Fatalf("created=%v err=%v", created, err)
	}
	created, err = SeedFlowThread(ctx, dst, "dst", "src", map[string]json.RawMessage{"value": json.RawMessage(`"x"`)}, nil)
	if err != nil || created {
		t.Fatalf("second created=%v err=%v", created, err)
	}
}

func TestMigrationSkipsUnsupportedInFlightShapes(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		thread string
		task   checkpoint.Task
	}{
		{thread: "deferred", task: checkpoint.Task{ID: "1:d:0", Node: "d", Deferred: true}},
		{thread: "parent|1:sub:0", task: checkpoint.Task{}},
	} {
		saver := checkpoint.NewMemory()
		cp := checkpoint.Checkpoint{ThreadID: tc.thread, ID: "cp1", Next: []checkpoint.Task{tc.task}}
		if err := saver.Put(ctx, cp); err != nil {
			t.Fatal(err)
		}
		rep, err := MigrateCheckpoints(ctx, saver, log.NewMemory(), CheckpointOptions{InFlight: true})
		if err != nil || len(rep.Threads) != 1 || rep.Threads[0].Status != "skipped" {
			t.Fatalf("%s: rep=%+v err=%v", tc.thread, rep, err)
		}
	}
}
