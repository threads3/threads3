package session

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/threads3/threads3/schema"
)

// A v1 log opened by a build of format v2: readers migrate in memory,
// the writer publishes session.v2.jsonl and leaves v1 untouched.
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
	v1 := filepath.Join(dir, "s", "session.v1.jsonl")
	before, _ := os.ReadFile(v1)

	formatVersion = 2
	migrations[1] = func(head json.RawMessage, es []json.RawMessage) (json.RawMessage, []json.RawMessage, error) {
		out := make([]json.RawMessage, len(es))
		for i, raw := range es {
			var e Entry
			if err := json.Unmarshal(raw, &e); err != nil {
				return nil, nil, err
			}
			m, _ := Message.Decode(e)
			m.Content[0].Text = "migrated"
			e.Data, _ = json.Marshal(m)
			out[i], _ = json.Marshal(e)
		}
		return head, out, nil
	}
	t.Cleanup(func() { formatVersion = Version; delete(migrations, 1) })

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
	if got := text(r); got != "migrated" || r.Header().Version != 2 {
		t.Fatalf("reader: %q version %d", got, r.Header().Version)
	}
	r.Close()
	if _, err := os.Stat(filepath.Join(dir, "s", "session.v2.jsonl")); !os.IsNotExist(err) {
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
	if after, _ := os.ReadFile(v1); string(after) != string(before) {
		t.Fatal("the v1 generation was rewritten")
	}
	info, err := st.Stat(ctx, "s")
	if err != nil || info.Entries != 2 || info.Header.Version != 2 {
		t.Fatalf("Stat after migration: %+v %v", info, err)
	}

	delete(migrations, 1)
	formatVersion = 3
	if _, err := st.Open(ctx, "s", ReadOnly); err == nil {
		t.Fatal("opened a log with no migration path")
	}
}
