package log

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/threads3/threads3/schema"
)

// A v2 log opened by a build of format v3: readers migrate in memory,
// the writer publishes session.v3.jsonl and leaves v2 untouched.
func TestMigration(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st := NewJSONL(dir)
	h, err := st.Create(ctx, Header{ID: "s"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Append(ctx, Message.MustNew(schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "old"}}})); err != nil {
		t.Fatal(err)
	}
	h.Close()
	v2 := filepath.Join(dir, "s", "session.v2.jsonl")
	before, _ := os.ReadFile(v2)

	formatVersion = 3
	migrations[2] = func(head json.RawMessage, es []json.RawMessage) (json.RawMessage, []json.RawMessage, error) {
		out := make([]json.RawMessage, len(es))
		for i, raw := range es {
			var batch []Entry
			if err := json.Unmarshal(raw, &batch); err != nil {
				return nil, nil, err
			}
			for i := range batch {
				m, _ := Message.Decode(batch[i])
				m.Content[0].Text = "migrated"
				batch[i].Data, _ = json.Marshal(m)
			}
			out[i], _ = json.Marshal(batch)
		}
		return head, out, nil
	}
	t.Cleanup(func() { formatVersion = Version; delete(migrations, 2) })

	text := func(h Handle) string {
		t.Helper()
		es, err := All(ctx, h)
		if err != nil || len(es) != 1 {
			t.Fatalf("%d entries, %v", len(es), err)
		}
		m, _ := Message.Decode(es[0])
		return schema.Text(m.Content)
	}
	r, err := st.Open(ctx, "s", ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	if got := text(r); got != "migrated" || r.Header().Version != 3 {
		t.Fatalf("reader: %q version %d", got, r.Header().Version)
	}
	r.Close()
	if _, err := os.Stat(filepath.Join(dir, "s", "session.v3.jsonl")); !os.IsNotExist(err) {
		t.Fatal("a reader published a migrated generation")
	}
	w, err := st.Open(ctx, "s", ReadWrite)
	if err != nil {
		t.Fatal(err)
	}
	if got := text(w); got != "migrated" {
		t.Fatalf("writer: %q", got)
	}
	if _, err := w.Append(ctx, Message.MustNew(schema.Message{Role: schema.RoleAssistant})); err != nil {
		t.Fatal(err)
	}
	w.Close()
	if after, _ := os.ReadFile(v2); string(after) != string(before) {
		t.Fatal("the v2 generation was rewritten")
	}
	info, err := st.Stat(ctx, "s")
	if err != nil || info.Entries != 2 || info.Header.Version != 3 {
		t.Fatalf("Stat after migration: %+v %v", info, err)
	}

	delete(migrations, 2)
	formatVersion = 4
	if _, err := st.Open(ctx, "s", ReadOnly); err == nil {
		t.Fatal("opened a log with no migration path")
	}
}

func TestV1JSONLLogMigratesToBatchFraming(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	sess := filepath.Join(dir, "s")
	if err := os.MkdirAll(sess, 0o755); err != nil {
		t.Fatal(err)
	}
	msg := Message.MustNew(schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "old"}}})
	msg.ID = "m1"
	entry, err := json.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte(`{"type":"session","id":"s","version":1}` + "\n" + string(entry) + "\n")
	if err := os.WriteFile(filepath.Join(sess, "session.v1.jsonl"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	st := NewJSONL(dir)
	h, err := st.Open(ctx, "s", ReadWrite)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	es, err := All(ctx, h)
	if err != nil || len(es) != 1 || es[0].Seq != 0 {
		t.Fatalf("migrated entries %+v err=%v", es, err)
	}
	if _, err := h.Append(ctx, Message.MustNew(schema.Message{Role: schema.RoleAssistant})); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(filepath.Join(sess, "session.v2.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("migrated mode = %o, want 600", info.Mode().Perm())
	}
}
