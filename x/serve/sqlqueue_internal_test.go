package serve

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/threads3/threads3/log"
)

// blockingQueueConn makes every queue DDL statement wait for its caller
// context. It is a driver-level regression harness for a schema lock or a
// network connection that accepts but never answers; no real database is
// needed to prove whether database/sql receives the startup deadline.
type blockingQueueDriver struct{}

type blockingQueueConn struct{}

func init() {
	sql.Register("threads3-blocking-queue-schema", blockingQueueDriver{})
}

func (blockingQueueDriver) Open(string) (driver.Conn, error) { return blockingQueueConn{}, nil }
func (blockingQueueConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("blocking queue driver does not prepare statements")
}
func (blockingQueueConn) Close() error { return nil }
func (blockingQueueConn) Begin() (driver.Tx, error) {
	return nil, errors.New("blocking queue driver does not begin transactions")
}
func (blockingQueueConn) ExecContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Result, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestNewSQLQueueContextCancellationUnblocksSchema reproduces the startup
// hang that motivated the context-aware constructor: schema creation inside
// NewSQLQueue must end with the caller's network startup deadline rather than
// outlive it on context.Background.
func TestNewSQLQueueContextCancellationUnblocksSchema(t *testing.T) {
	db, err := sql.Open("threads3-blocking-queue-schema", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	started := time.Now()
	_, err = NewSQLQueueContext(ctx, db, log.Postgres, "cancel-schema")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("queue schema constructor error = %v", err)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("queue schema constructor ignored cancellation for %s", elapsed)
	}
}

func TestMarshalSQLWorkerHeartbeatBoundsCanonicalPayload(t *testing.T) {
	// The byte cap is in addition to the count cap because encoding/json escapes
	// non-ASCII UTF-8 and control bytes. Construct a legal count of individually
	// legal names whose canonical wire form must still be rejected as oversized.
	agents := make([]SQLWorkerAgent, maxSQLWorkerAgents)
	for i := range agents {
		agents[i] = SQLWorkerAgent{
			Name:      strings.Repeat("\u2028", 60) + fmt.Sprintf("-%d", i),
			Placement: strings.Repeat("\u2029", 60),
		}
	}
	if _, err := marshalSQLWorkerHeartbeat(SQLWorkerHeartbeat{Agents: agents}); err == nil || !strings.Contains(err.Error(), "payload is") {
		t.Fatalf("oversized heartbeat payload error = %v", err)
	}
	payload, err := marshalSQLWorkerHeartbeat(SQLWorkerHeartbeat{})
	if err != nil {
		t.Fatal(err)
	}
	if payload != "{\"placements\":[],\"agents\":[]}" {
		t.Fatalf("empty heartbeat canonical payload %q", payload)
	}
}

func TestMarshalSQLWorkerHeartbeatCanonicalizesMetadata(t *testing.T) {
	payload, err := marshalSQLWorkerHeartbeat(SQLWorkerHeartbeat{Agents: []SQLWorkerAgent{{
		Name:     "task",
		Metadata: json.RawMessage(" { \"thread\": \"local/operator/task\", \"issue\": 7 } "),
	}}})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(payload, `"metadata":{"thread":"local/operator/task","issue":7}`) {
		t.Fatalf("metadata was not compacted verbatim in canonical payload: %s", payload)
	}
	for name, metadata := range map[string]json.RawMessage{
		"array":        json.RawMessage(`[]`),
		"scalar":       json.RawMessage(`1`),
		"invalid JSON": json.RawMessage(`{`),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := marshalSQLWorkerHeartbeat(SQLWorkerHeartbeat{Agents: []SQLWorkerAgent{{Name: "task", Metadata: metadata}}})
			if err == nil || !strings.Contains(err.Error(), "metadata") {
				t.Fatalf("invalid metadata error = %v", err)
			}
		})
	}
	oversized := json.RawMessage(`{"padding":"` + strings.Repeat("x", maxSQLWorkerAgentMetadataBytes) + `"}`)
	if _, err := marshalSQLWorkerHeartbeat(SQLWorkerHeartbeat{Agents: []SQLWorkerAgent{{Name: "task", Metadata: oversized}}}); err == nil || !strings.Contains(err.Error(), "metadata is") {
		t.Fatalf("oversized metadata error = %v", err)
	}
}

func TestMarshalSQLWorkerHeartbeatAccountsForEscapedMetadata(t *testing.T) {
	// JSON escaping expands every '<' to six bytes when the metadata object is
	// embedded in the canonical heartbeat. This input is below the raw 4 KiB
	// metadata cap but above it in the stored representation; accepting it
	// would make ListWorkers reject the entire directory on the next read.
	metadata := json.RawMessage(`{"padding":"` + strings.Repeat("<", maxSQLWorkerAgentMetadataBytes-16) + `"}`)
	if len(metadata) >= maxSQLWorkerAgentMetadataBytes {
		t.Fatalf("test metadata must start below the raw cap, got %d", len(metadata))
	}
	if _, err := marshalSQLWorkerHeartbeat(SQLWorkerHeartbeat{Agents: []SQLWorkerAgent{{Name: "task", Metadata: metadata}}}); err == nil || !strings.Contains(err.Error(), "encoded metadata") {
		t.Fatalf("escaped metadata write error = %v", err)
	}
}
