package runtime_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/integrations/store/postgres"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// pgTestStore opens a Postgres store in a dedicated schema created for
// this test and dropped on cleanup. THREADS3_PG_DSN must be set (the
// caller, testStore, checks); scripts/pgtest.sh provides it.
func pgTestStore(t *testing.T, dsn string) store.Store {
	t.Helper()
	ctx := context.Background()

	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	schema := "t3_" + hex.EncodeToString(b[:]) // generated; safe to inline

	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("pg connect: %v", err)
	}
	if _, err := admin.Exec(ctx, `CREATE SCHEMA `+schema); err != nil {
		admin.Close(ctx)
		t.Fatalf("create schema: %v", err)
	}
	// LIFO cleanup: the store must close before its schema is dropped,
	// so register the drop first.
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(),
			`DROP SCHEMA `+schema+` CASCADE`); err != nil {
			t.Logf("drop schema %s: %v", schema, err)
		}
		admin.Close(context.Background())
	})

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	// OpenConfig keeps the runtime params; ConnString() would drop them.
	st, err := postgres.OpenConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("open pg store: %v", err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

// TestPGGuard exercises the advisory-lock guard directly: one holder,
// second acquire fails, release frees it.
func TestPGGuard(t *testing.T) {
	dsn := pgDSN(t)
	st, err := postgres.Open(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	inst := fmt.Sprintf("threads3-test-%s", t.Name())
	release, lost, err := st.AcquireGuard(context.Background(), inst)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	select {
	case <-lost:
		t.Fatal("lost closed while held")
	default:
	}
	if _, _, err := st.AcquireGuard(context.Background(), inst); err == nil {
		t.Fatal("second acquire succeeded while held")
	}
	release()
	release2, _, err := st.AcquireGuard(context.Background(), inst)
	if err != nil {
		t.Fatalf("re-acquire after release: %v", err)
	}
	release2()
}

// pgDSN returns the test DSN or skips.
func pgDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("THREADS3_PG_DSN")
	if dsn == "" {
		t.Skip("THREADS3_PG_DSN not set")
	}
	return dsn
}

// TestPGSiblingSettleCAS forces a sibling commit on the run row while a
// Decide settlement is mid-transaction: the settle has read the run at a
// stale version, so its run-row CAS loses under READ COMMITTED and the
// transaction aborts with state_conflict. transactRetry must re-run the
// whole callback — the Decide still succeeds and the run proceeds —
// instead of surfacing the conflict to the caller.
func TestPGSiblingSettleCAS(t *testing.T) {
	dsn := pgDSN(t)
	st := pgTestStore(t, dsn)

	danger := funcTool("danger", tool.EffectWorkspaceWrite,
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("did", false), nil
		})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "danger", json.RawMessage(`{"p":"x"}`))},
		{Message: textMsg("done")},
	}})
	cfg := runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fm},
		Tools:  regWith(t, danger), Workdir: t.TempDir(), Retry: fastRetry(),
	}
	// The hook fires inside settleApprovalTx after the run row is read
	// and before approval.resolved takes the run-row lock. On the first
	// attempt it signals the test — which commits a sibling run update —
	// then blocks until released, so the settle's CAS is guaranteed to
	// lose. The retried attempt's invocation passes straight through.
	var fired atomic.Int32
	signal, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	cfg.SetBeforeSettleEvent(func() {
		fired.Add(1)
		once.Do(func() {
			close(signal)
			<-release
		})
	})
	e, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("runtime.New: %v", err)
	}
	t.Cleanup(func() { e.Close() })

	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: suggestDef("danger"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	v, err := e.Wait(waitCtx(t), ref.RunID)
	if err != nil {
		t.Fatalf("wait: %v", err)
	}
	if v.Record.WaitReason != store.WaitApproval || len(v.Pending) != 1 {
		t.Fatalf("status=%s/%s pending=%d, want waiting/approval with 1 pending",
			v.Record.Status, v.Record.WaitReason, len(v.Pending))
	}

	done := make(chan error, 1)
	go func() {
		done <- e.Decide(context.Background(), runtime.Decision{
			CallID: v.Pending[0].CallID, Approve: true, Actor: "test"})
	}()

	<-signal // settle has read the run row; commit a sibling update now
	if err := st.Transact(context.Background(), func(tx store.Tx) error {
		r, err := tx.Runs().Get(context.Background(), v.Record.Scope, ref.RunID)
		if err != nil {
			return err
		}
		r.UpdatedAt = time.Now()
		return tx.Runs().Update(context.Background(), &r, r.Version)
	}); err != nil {
		t.Fatalf("sibling run update: %v", err)
	}
	close(release)

	if err := <-done; err != nil {
		t.Fatalf("decide after sibling CAS conflict: %v", err)
	}
	if n := fired.Load(); n < 2 {
		t.Fatalf("settle hook fired %d times; want >=2 (retried after conflict)", n)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
}
