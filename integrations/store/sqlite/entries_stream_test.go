package sqlite_test

import (
	"bufio"
	"context"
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
