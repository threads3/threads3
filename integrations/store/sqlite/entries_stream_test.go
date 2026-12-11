package sqlite_test

import (
	"bufio"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/x/serve"
)

func readSQLiteStreamEntry(t *testing.T, reader *bufio.Reader) string {
	t.Helper()
	for {
		var block strings.Builder
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				t.Fatalf("read SQLite entries stream: %v", err)
			}
			if line == "\n" || line == "\r\n" {
				break
			}
			block.WriteString(line)
		}
		if strings.Contains(block.String(), "event: entry\n") {
			return block.String()
		}
	}
}

// TestSQLRangeReader exercises the direct ranged read used by long-lived
// streams. It is in the SQLite integration module because the main module
// deliberately links no SQL driver.
func TestSQLRangeReader(t *testing.T) {
	db := openSessionDB(t)
	store, err := log.NewSQL(db, log.SQLite, "range-reader")
	if err != nil {
		t.Fatal(err)
	}
	ranged, ok := store.(log.RangeReader)
	if !ok {
		t.Fatal("SQL store does not implement RangeReader")
	}
	writer, err := store.Create(t.Context(), log.Header{ID: "sql-ranged"})
	if err != nil {
		t.Fatal(err)
	}
	texts := []string{"sql-one", "sql-two", "sql-three"}
	for _, text := range texts {
		entry := log.Message.MustNew(schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: text}}})
		if _, err := writer.Append(t.Context(), entry); err != nil {
			writer.Close()
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	entries, err := ranged.ReadEntries(t.Context(), "sql-ranged", 1, 1)
	if err != nil || len(entries) != 1 || entries[0].Seq != 1 || !strings.Contains(string(entries[0].Data), "sql-two") {
		t.Fatalf("SQL bounded range: %+v, %v", entries, err)
	}
	entries, err = ranged.ReadEntries(t.Context(), "sql-ranged", -1, 0)
	if err != nil || len(entries) != 3 || entries[0].Seq != 0 || entries[2].Seq != 2 {
		t.Fatalf("SQL full range: %d entries, %v", len(entries), err)
	}
	entries, err = ranged.ReadEntries(t.Context(), "sql-ranged", 3, 10)
	if err != nil || len(entries) != 0 {
		t.Fatalf("SQL end cursor: %d entries, %v", len(entries), err)
	}
	if _, err := ranged.ReadEntries(t.Context(), "missing", 0, 1); !errors.Is(err, log.ErrNotFound) {
		t.Fatalf("SQL missing thread: %v, want ErrNotFound", err)
	}
}

// TestSQLRangeReaderRebuildsLegacyAuditHashes covers rows written before the
// audit chain column was populated. Ordinary handles rebuild those hashes
// while loading from the beginning; ranged reads must expose the same logical
// entries rather than the raw legacy NULL-equivalent empty hash.
func TestSQLRangeReaderRebuildsLegacyAuditHashes(t *testing.T) {
	db := openSessionDB(t)
	store, err := log.NewSQL(db, log.SQLite, "legacy-range-hashes")
	if err != nil {
		t.Fatal(err)
	}
	writer, err := store.Create(t.Context(), log.Header{ID: "legacy-hashes"})
	if err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{"legacy-one", "legacy-two"} {
		entry := log.Message.MustNew(schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: text}}})
		if _, err := writer.Append(t.Context(), entry); err != nil {
			writer.Close()
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE kernel_session_entries SET prev_hash='' WHERE scope='legacy-range-hashes' AND session_id='legacy-hashes'`); err != nil {
		t.Fatal(err)
	}
	handle, err := store.Open(t.Context(), "legacy-hashes", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Close()
	want, err := handle.Read(t.Context(), 1, 1)
	if err != nil || len(want) != 1 {
		t.Fatalf("handle legacy read: %+v, %v", want, err)
	}
	got, err := store.(log.RangeReader).ReadEntries(t.Context(), "legacy-hashes", 1, 1)
	if err != nil || len(got) != 1 {
		t.Fatalf("ranged legacy read: %+v, %v", got, err)
	}
	if got[0].PrevHash != want[0].PrevHash || got[0].PrevHash == "" {
		t.Fatalf("ranged legacy prev_hash %q, handle-equivalent %q", got[0].PrevHash, want[0].PrevHash)
	}
}

// TestEntriesStreamFollowsSQLiteAppends covers the deployment shape memory
// tests cannot prove: a control-plane follower must observe entries committed
// through a different write handle of the same SQL database, which is how an
// independent worker process shares the durable thread log.
func TestEntriesStreamFollowsSQLiteAppends(t *testing.T) {
	db := openSessionDB(t)
	store, err := log.NewSQL(db, log.SQLite, "entries-stream")
	if err != nil {
		t.Fatal(err)
	}
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(fake.Reply("hello")), Store: store})
	if err != nil {
		t.Fatal(err)
	}
	registry := serve.NewRegistry()
	registry.Register("tester", func(context.Context) (serve.Agent, error) { return a, nil })
	server, err := serve.New(serve.Config{Agents: registry, Store: store, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()

	thread := "sqlite-stream-follow"
	writer, err := store.Create(t.Context(), log.Header{ID: thread})
	if err != nil {
		t.Fatal(err)
	}
	first := log.Message.MustNew(schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "sqlite-first"}}})
	if _, err := writer.Append(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server.Handler())
	defer httpServer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", httpServer.URL+"/v1/threads/"+thread+"/entries/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 4 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("SQLite entries stream status %d", resp.StatusCode)
	}
	reader := bufio.NewReader(resp.Body)
	if block := readSQLiteStreamEntry(t, reader); !strings.Contains(block, "sqlite-first") {
		t.Fatalf("initial SQLite stream block %q", block)
	}

	writer, err = store.Open(t.Context(), thread, log.ReadWrite)
	if err != nil {
		t.Fatal(err)
	}
	second := log.Message.MustNew(schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "sqlite-second"}}})
	if _, err := writer.Append(t.Context(), second); err != nil {
		writer.Close()
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if block := readSQLiteStreamEntry(t, reader); !strings.Contains(block, "sqlite-second") {
		t.Fatalf("follow SQLite stream block %q", block)
	}
	cancel()
}
