// Package checkpointtest is the contract suite every checkpoint.Saver must
// pass.
package checkpointtest

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/threads3/framework/kernel/checkpoint"
)

// Run checks s against the Saver contract.
func Run(t *testing.T, s checkpoint.Saver) {
	ctx := context.Background()
	if _, err := s.Get(ctx, "nope", ""); !errors.Is(err, checkpoint.ErrNotFound) {
		t.Fatalf("missing thread: %v", err)
	}
	put := func(thread, id, parent string, step int) {
		t.Helper()
		err := s.Put(ctx, checkpoint.Checkpoint{ThreadID: thread, ID: id, ParentID: parent, Step: step, Source: checkpoint.SourceLoop,
			Values:    map[string]json.RawMessage{"n": json.RawMessage(`1`)},
			Next:      []checkpoint.Task{{ID: id + "-t", Node: "a", Writes: []checkpoint.Write{{Channel: "x", Value: json.RawMessage(`"v"`)}}}},
			CreatedAt: time.Now().UTC()})
		if err != nil {
			t.Fatal(err)
		}
	}
	put("t1", "c1", "", 0)
	put("t1", "c2", "c1", 1)
	put("t2", "d1", "", 0)
	put("t1", "c0", "c1", 1) // a fork: latest is insertion order, not id order

	latest, err := s.Get(ctx, "t1", "")
	if err != nil || latest.ID != "c0" || latest.ParentID != "c1" {
		t.Fatalf("latest = %+v, %v", latest, err)
	}
	c2, err := s.Get(ctx, "t1", "c2")
	if err != nil || c2.Step != 1 || string(c2.Values["n"]) != "1" || len(c2.Next) != 1 || c2.Next[0].Writes[0].Channel != "x" {
		t.Fatalf("c2 = %+v, %v", c2, err)
	}
	if _, err := s.Get(ctx, "t1", "d1"); !errors.Is(err, checkpoint.ErrNotFound) {
		t.Fatalf("foreign checkpoint: %v", err)
	}
	list, err := s.List(ctx, "t1", 0)
	if err != nil || len(list) != 3 || list[0].ID != "c0" || list[2].ID != "c1" {
		t.Fatalf("list = %v, %v", ids(list), err)
	}
	if list, _ := s.List(ctx, "t1", 2); len(list) != 2 {
		t.Fatalf("limit: %v", ids(list))
	}

	for i, k := range []string{checkpoint.KindResult, checkpoint.KindInterrupt, checkpoint.KindResume} {
		if err := s.PutRecord(ctx, "t1", "c2", checkpoint.Record{TaskID: "task", Kind: k, Data: json.RawMessage([]byte{'0' + byte(i)})}); err != nil {
			t.Fatal(err)
		}
	}
	recs, err := s.Records(ctx, "t1", "c2")
	if err != nil || len(recs) != 3 || recs[0].Kind != checkpoint.KindResult || recs[2].Kind != checkpoint.KindResume || string(recs[1].Data) != "1" {
		t.Fatalf("records = %+v, %v", recs, err)
	}
	if recs, _ := s.Records(ctx, "t1", "c1"); len(recs) != 0 {
		t.Fatalf("records of another checkpoint: %+v", recs)
	}
	if err := s.PutRecord(ctx, "t1", "c1", checkpoint.Record{TaskID: "other", Kind: checkpoint.KindResult, Data: json.RawMessage(`"x"`)}); err != nil {
		t.Fatal(err)
	}
	all, err := checkpoint.AllRecords(ctx, s, "t1")
	if err != nil || len(all) != 2 || len(all["c2"]) != 3 || all["c2"][2].Kind != checkpoint.KindResume || len(all["c1"]) != 1 || string(all["c1"][0].Data) != `"x"` {
		t.Fatalf("all records = %+v, %v", all, err)
	}

	if err := s.DeleteThread(ctx, "t1"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(ctx, "t1", ""); !errors.Is(err, checkpoint.ErrNotFound) {
		t.Fatalf("deleted thread: %v", err)
	}
	if recs, _ := s.Records(ctx, "t1", "c2"); len(recs) != 0 {
		t.Fatalf("deleted records: %+v", recs)
	}
	if _, err := s.Get(ctx, "t2", ""); err != nil {
		t.Fatalf("other thread gone: %v", err)
	}
}

func ids(cps []checkpoint.Checkpoint) []string {
	var out []string
	for _, cp := range cps {
		out = append(out, cp.ID)
	}
	return out
}
