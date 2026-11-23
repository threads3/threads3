package checkpoint_test

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/threads3/threads3/kernel/checkpoint"
	"github.com/threads3/threads3/kernel/checkpoint/checkpointtest"
	"github.com/threads3/threads3/kernel/checkpoint/sqlite"
)

func TestEncryptedSaverContract(t *testing.T) {
	s, err := checkpoint.Encrypted(checkpoint.NewMemory(), bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	checkpointtest.Run(t, s)
}

// Over a StepCommitter (sqlite) the wrapper keeps one-transaction steps,
// and what they store is sealed too.
func TestEncryptedSaverKeepsSteps(t *testing.T) {
	ctx := context.Background()
	inner, err := sqlite.Open(filepath.Join(t.TempDir(), "ckpt.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer inner.Close()
	s, _ := checkpoint.Encrypted(inner, bytes.Repeat([]byte{3}, 32))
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
	// an unencrypted value is refused, never passed through
	inner.Put(ctx, checkpoint.Checkpoint{ThreadID: "plain", ID: "c0", Values: map[string]json.RawMessage{"msg": json.RawMessage(`"hi"`)}})
	if _, err := s.Get(ctx, "plain", "c0"); err == nil {
		t.Fatal("a plain checkpoint read through the encrypted saver")
	}
}

// TestEncryptedSaverBindsContextAAD verifies that enc:v2 ciphertexts cannot be
// transplanted across threads, channels, checkpoints, or records, while legacy
// enc:v1 entries remain readable.
func TestEncryptedSaverBindsContextAAD(t *testing.T) {
	ctx := context.Background()
	key := bytes.Repeat([]byte{9}, 32)
	inner := checkpoint.NewMemory()
	s, err := checkpoint.Encrypted(inner, key)
	if err != nil {
		t.Fatal(err)
	}
	secret := json.RawMessage(`"tenant-a-secret"`)
	if err := s.Put(ctx, checkpoint.Checkpoint{
		ThreadID: "thread-a",
		ID:       "cp1",
		Values:   map[string]json.RawMessage{"msg": secret},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.PutRecord(ctx, "thread-a", "cp1", checkpoint.Record{
		TaskID: "0:n:0", Kind: checkpoint.KindResult, Data: secret,
	}); err != nil {
		t.Fatal(err)
	}
	rawCP, _ := inner.Get(ctx, "thread-a", "cp1")
	rawRecs, _ := inner.Records(ctx, "thread-a", "cp1")
	ct := rawCP.Values["msg"]

	// 1. Copy ciphertext into another thread -> must fail AAD verification.
	_ = inner.Put(ctx, checkpoint.Checkpoint{ThreadID: "thread-b", ID: "cp1", Values: map[string]json.RawMessage{"msg": ct}})
	if _, err := s.Get(ctx, "thread-b", "cp1"); err == nil {
		t.Fatal("cross-thread ciphertext swap succeeded")
	}
	// 2. Copy ciphertext into another channel on the same thread -> must fail.
	_ = inner.Put(ctx, checkpoint.Checkpoint{ThreadID: "thread-a", ID: "cp1-swap", Values: map[string]json.RawMessage{"other": ct}})
	if _, err := s.Get(ctx, "thread-a", "cp1-swap"); err == nil {
		t.Fatal("cross-channel ciphertext swap succeeded")
	}
	// 3. Copy record ciphertext into another thread -> must fail.
	_ = inner.PutRecord(ctx, "thread-b", "cp1", rawRecs[0])
	if _, err := s.Records(ctx, "thread-b", "cp1"); err == nil {
		t.Fatal("cross-thread record ciphertext swap succeeded")
	}

	// 4. Legacy enc:v1 ciphertext (nil AAD) remains readable for backwards compatibility.
	blk, _ := aes.NewCipher(key)
	gcm, _ := cipher.NewGCM(blk)
	nonce := make([]byte, gcm.NonceSize())
	legacySealed := gcm.Seal(nonce, nonce, json.RawMessage(`"legacy-ok"`), nil)
	v1Raw, _ := json.Marshal("enc:v1:" + base64.StdEncoding.EncodeToString(legacySealed))
	_ = inner.Put(ctx, checkpoint.Checkpoint{ThreadID: "legacy", ID: "c0", Values: map[string]json.RawMessage{"msg": v1Raw}})
	got, err := s.Get(ctx, "legacy", "c0")
	if err != nil || string(got.Values["msg"]) != `"legacy-ok"` {
		t.Fatalf("legacy enc:v1 read failed: %v %+v", err, got)
	}
}
