package checkpoint_test

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/threads3/framework/kernel/checkpoint"
	"github.com/threads3/framework/kernel/checkpoint/checkpointtest"
)

func TestEncryptedSaverContract(t *testing.T) {
	s, err := checkpoint.Encrypted(checkpoint.NewMemory(), bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	checkpointtest.Run(t, s)
}

func TestEncryptedSaverSealsWhatItStores(t *testing.T) {
	ctx := context.Background()
	inner := checkpoint.NewMemory()
	s, _ := checkpoint.Encrypted(inner, bytes.Repeat([]byte{1}, 32))
	if _, ok := s.(checkpoint.Pruner); !ok {
		t.Fatal("the wrapper lost the saver's Pruner capability")
	}
	secret := json.RawMessage(`"card 4111-1111"`)
	cp := checkpoint.Checkpoint{ThreadID: "t", ID: "c1", Values: map[string]json.RawMessage{"msg": secret},
		Next: []checkpoint.Task{{ID: "1:n:0", Node: "n", Writes: []checkpoint.Write{{Channel: "msg", Value: secret}}}}}
	if err := s.Put(ctx, cp); err != nil {
		t.Fatal(err)
	}
	if err := s.PutRecord(ctx, "t", "c1", checkpoint.Record{TaskID: "1:n:0", Kind: checkpoint.KindResult, Data: secret}); err != nil {
		t.Fatal(err)
	}
	raw, _ := inner.Get(ctx, "t", "c1")
	recs, _ := inner.Records(ctx, "t", "c1")
	stored, _ := json.Marshal([]any{raw, recs})
	if strings.Contains(string(stored), "4111") {
		t.Fatalf("plaintext reached the store: %s", stored)
	}
	got, err := s.Get(ctx, "t", "c1")
	if err != nil || string(got.Values["msg"]) != string(secret) || string(got.Next[0].Writes[0].Value) != string(secret) {
		t.Fatalf("round trip: %v %+v", err, got)
	}
	if rs, err := s.Records(ctx, "t", "c1"); err != nil || string(rs[0].Data) != string(secret) {
		t.Fatalf("records: %v %+v", err, rs)
	}
	other, _ := checkpoint.Encrypted(inner, bytes.Repeat([]byte{2}, 32))
	if _, err := other.Get(ctx, "t", "c1"); err == nil {
		t.Fatal("a wrong key read the checkpoint")
	}
	// a thread written before encryption was enabled still reads
	inner.Put(ctx, checkpoint.Checkpoint{ThreadID: "old", ID: "c0", Values: map[string]json.RawMessage{"msg": json.RawMessage(`"hi"`)}})
	if got, err := s.Get(ctx, "old", "c0"); err != nil || string(got.Values["msg"]) != `"hi"` {
		t.Fatalf("plain checkpoint: %v %+v", err, got)
	}
}
