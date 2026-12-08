package log_test

import (
	"context"
	"crypto/ed25519"
	"testing"

	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

func TestCheckpointingStoreAppendsPeriodicSignedCheckpoint(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	store := log.CheckpointingStore(log.NewMemory(), log.CheckpointConfig{Private: priv, KeyID: "k", Every: 2})
	h, err := store.Create(context.Background(), log.Header{ID: "cp"})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	msg := func(s string) log.Entry {
		return log.Message.MustNew(schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: s}}})
	}
	if _, err := h.Append(context.Background(), msg("one"), msg("two")); err != nil {
		t.Fatal(err)
	}
	entries, err := log.All(context.Background(), h)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 3 || !log.AuditCheckpoint.Is(entries[2]) {
		t.Fatalf("entries len=%d types=%v", len(entries), []string{entries[0].Type, entries[len(entries)-1].Type})
	}
	if err := log.VerifyChain(entries); err != nil {
		t.Fatal(err)
	}
	if err := log.VerifyCheckpoint(pub, entries[2], entries, "cp"); err != nil {
		t.Fatal(err)
	}
}

func TestCheckpointingStoreUsesGeneratedThreadID(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	store := log.CheckpointingStore(log.NewMemory(), log.CheckpointConfig{Private: priv, Every: 1})
	h, err := store.Create(context.Background(), log.Header{})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	msg := log.Message.MustNew(schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "one"}}})
	if _, err := h.Append(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	entries, err := log.All(context.Background(), h)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 || !log.AuditCheckpoint.Is(entries[1]) {
		t.Fatalf("entries len=%d", len(entries))
	}
	if err := log.VerifyCheckpoint(pub, entries[1], entries, h.Header().ID); err != nil {
		t.Fatal(err)
	}
}

func TestCheckpointingStoreTriggersWhenBatchCrossesInterval(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	store := log.CheckpointingStore(log.NewMemory(), log.CheckpointConfig{Private: priv, Every: 2})
	h, err := store.Create(context.Background(), log.Header{ID: "cp-cross"})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	msg := func(s string) log.Entry {
		return log.Message.MustNew(schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: s}}})
	}
	if _, err := h.Append(context.Background(), msg("one"), msg("two"), msg("three")); err != nil {
		t.Fatal(err)
	}
	entries, err := log.All(context.Background(), h)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 4 || !log.AuditCheckpoint.Is(entries[3]) {
		t.Fatalf("crossing batch did not checkpoint: len=%d", len(entries))
	}
}
