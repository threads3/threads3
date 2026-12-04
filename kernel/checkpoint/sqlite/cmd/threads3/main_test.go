package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/threads3/threads3/flow"
	"github.com/threads3/threads3/kernel/checkpoint"
	"github.com/threads3/threads3/kernel/checkpoint/sqlite"
	"github.com/threads3/threads3/log"
)

func TestMigrateCheckpointsCommand(t *testing.T) {
	dir := t.TempDir()
	db := filepath.Join(dir, "checkpoints.db")
	saver, err := sqlite.Open(db)
	if err != nil {
		t.Fatal(err)
	}
	cp := checkpoint.Checkpoint{ThreadID: "thread", ID: "cp1", CreatedAt: time.Now(), Values: map[string]json.RawMessage{
		"value": json.RawMessage(`"x"`),
	}}
	if err := saver.Put(context.Background(), cp); err != nil {
		t.Fatal(err)
	}
	if err := saver.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(db, 0o600); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "out")
	args := []string{"-sqlite", db, "-out", out}
	if err := migrateCheckpoints(args); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(filepath.Join(out, "thread", "session.v2.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("exported mode = %o, want 600", info.Mode().Perm())
	}
	if err := migrateCheckpoints(args); err != nil {
		t.Fatalf("second run: %v", err)
	}
	type state struct {
		Value string `json:"value"`
	}
	runs := 0
	g := flow.NewStateGraph[state]().AddNode("work", func(context.Context, state) (state, error) {
		runs++
		return state{}, nil
	}).AddEdge(flow.START, "work")
	r, err := g.Compile()
	if err != nil {
		t.Fatal(err)
	}
	res, err := r.Invoke(context.Background(), log.NewJSONL(out), "thread", nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.Out.Value != "x" || runs != 0 {
		t.Fatalf("out=%+v runs=%d", res.Out, runs)
	}
}
