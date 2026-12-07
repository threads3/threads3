package log_test

import (
	"context"
	"crypto/ed25519"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

func appendAuditMessages(t *testing.T, h log.Handle, texts ...string) []log.Entry {
	t.Helper()
	var out []log.Entry
	for _, text := range texts {
		e := log.Message.MustNew(schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: text}}})
		stored, err := h.Append(context.Background(), e)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, stored...)
	}
	return out
}

func TestAuditChainVerifyAndTamper(t *testing.T) {
	store := log.NewMemory()
	h, err := store.Create(context.Background(), log.Header{ID: "audit"})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	stored := appendAuditMessages(t, h, "one", "two")
	if len(stored) != 2 || stored[0].PrevHash != "" || stored[1].PrevHash == "" {
		t.Fatalf("hashes not populated: %#v", stored)
	}
	entries, err := log.All(context.Background(), h)
	if err != nil {
		t.Fatal(err)
	}
	if err := log.VerifyChain(entries); err != nil {
		t.Fatal(err)
	}
	tampered := append([]log.Entry(nil), entries...)
	tampered[0].Data = []byte(`{"id":"x","role":"user","content":[{"type":"text","text":"evil"}],"created_at":"0001-01-01T00:00:00Z"}`)
	if err := log.VerifyChain(tampered); err == nil {
		t.Fatal("tampered parent accepted")
	}
	exported, err := log.ExportChain(entries)
	if err != nil {
		t.Fatal(err)
	}
	if len(exported) == 0 {
		t.Fatal("empty export")
	}
}

func TestAuditCheckpointSignVerify(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	store := log.NewMemory()
	h, err := store.Create(context.Background(), log.Header{ID: "signed"})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	appendAuditMessages(t, h, "one")
	entries, err := log.All(context.Background(), h)
	if err != nil {
		t.Fatal(err)
	}
	checkpoint, err := log.SignCheckpoint(priv, "test", "signed", entries)
	if err != nil {
		t.Fatal(err)
	}
	if err := log.VerifyCheckpoint(pub, checkpoint, entries, "signed"); err != nil {
		t.Fatal(err)
	}
	if err := log.VerifyCheckpoint(pub, checkpoint, entries, "other-thread"); err == nil {
		t.Fatal("checkpoint accepted for another thread")
	}
	entries[0].Data = append([]byte(nil), entries[0].Data...)
	entries[0].Data = append(entries[0].Data[:len(entries[0].Data)-1], ' ')
	if err := log.VerifyCheckpoint(pub, checkpoint, entries, "signed"); err == nil {
		t.Fatal("modified anchor accepted")
	}
}

func TestAgentEntriesCarryAuditHashes(t *testing.T) {
	a, err := agent.New(agent.Config{Name: "audit", Model: fake.New(fake.Config{Steps: []fake.Step{{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "ok"}}}}}})})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Run(context.Background(), "hello")
	if err != nil {
		t.Fatal(err)
	}
	entries, err := a.Entries(context.Background(), res.Thread)
	if err != nil {
		t.Fatal(err)
	}
	if err := log.VerifyChain(entries); err != nil {
		t.Fatal(err)
	}
	if entries[len(entries)-1].PrevHash == "" {
		t.Fatal("last entry has no parent hash")
	}
}

func TestAgentRunsOnCheckpointingStore(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	store := log.CheckpointingStore(log.NewMemory(), log.CheckpointConfig{Private: priv, Every: 2})
	a, err := agent.New(agent.Config{Name: "audit-cp", Store: store, Model: fake.New(fake.Config{Steps: []fake.Step{{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "ok"}}}}}})})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Run(context.Background(), "hello")
	if err != nil {
		t.Fatal(err)
	}
	entries, err := a.Entries(context.Background(), res.Thread)
	if err != nil {
		t.Fatal(err)
	}
	if err := log.VerifyChain(entries); err != nil {
		t.Fatal(err)
	}
}

func TestCompactionTaintProjectsIntoView(t *testing.T) {
	comp := log.Compaction.MustNew(log.CompactionData{Summary: "summary", Taint: schema.TaintUntrusted})
	v, err := log.BuildView([]log.Entry{comp})
	if err != nil {
		t.Fatal(err)
	}
	if len(v.Messages) != 1 || !schema.HasUntrusted(v.Messages[0].Content) {
		t.Fatalf("compaction taint missing: %+v", v.Messages)
	}
}
