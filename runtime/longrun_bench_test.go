package runtime_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/integrations/store/postgres"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// TestLongRunScaling (THREADS3_BENCH=1): per-turn cost of one run of n
// tool-call turns. It should not grow with n.
func TestLongRunScaling(t *testing.T) {
	if os.Getenv("THREADS3_BENCH") == "" {
		t.Skip("set THREADS3_BENCH=1")
	}
	for _, n := range []int{25, 100, 200} {
		var steps []fake.Step
		for j := 0; j < n; j++ {
			steps = append(steps, fake.Step{Message: toolMsg(fmt.Sprintf("c%d", j), "echo", json.RawMessage(`{"text":"x"}`))})
		}
		steps = append(steps, fake.Step{Message: textMsg("done")})
		e := newEngine(t, testStore(t), fake.New(fake.Config{Steps: steps}), regWith(t, echoTool()))
		def := autoDef("echo")
		def.Budget = agent.Budget{MaxTurns: n + 5}
		start := time.Now()
		ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("go")})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		v, err := e.WaitTerminal(ctx, ref.RunID)
		cancel()
		if err != nil || v.Record.Status != store.RunSucceeded {
			t.Fatalf("%v %s", err, v.Record.Status)
		}
		d := time.Since(start)
		t.Logf("turns=%d total=%v per-turn=%v", n, d.Round(time.Millisecond), (d / time.Duration(n)).Round(10*time.Microsecond))
	}
}

// TestMultiInstanceScaling (THREADS3_BENCH=1): k engines on one store,
// each driving its own run of turns tool-call turns. Throughput
// (turns/sec) should grow with k on a multi-writer store.
func TestMultiInstanceScaling(t *testing.T) {
	if os.Getenv("THREADS3_BENCH") == "" {
		t.Skip("set THREADS3_BENCH=1")
	}
	const turns = 50
	// each engine gets its own store (its own connection pool), like real
	// instances sharing one database
	newStore, ok := multiStore(t)
	if !ok {
		t.Skip("multi-instance needs PostgreSQL")
	}
	for _, k := range []int{1, 2, 4} {
		var engines []*runtime.Engine
		// every engine can claim every run, so each gets the same model:
		// it calls echo until the request holds turns results, then answers
		for i := 0; i < k; i++ {
			e, err := runtime.New(context.Background(), runtime.Config{
				Store: newStore(), DefaultModel: "fake", Models: map[string]model.Model{"fake": countingModel{turns: turns}},
				Tools: regWith(t, echoTool()), Workdir: t.TempDir(), Retry: fastRetry(),
				MultiInstance: true, LeaseTTL: 5 * time.Second,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { e.Close() })
			engines = append(engines, e)
		}
		def := autoDef("echo")
		def.Budget = agent.Budget{MaxTurns: turns + 5}
		start := time.Now()
		errCh := make(chan error, k)
		for _, e := range engines {
			go func(e *runtime.Engine) {
				ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("go")})
				if err != nil {
					errCh <- err
					return
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
				defer cancel()
				v, err := e.WaitTerminal(ctx, ref.RunID)
				if err != nil {
					errCh <- err
					return
				}
				if v.Record.Status != store.RunSucceeded {
					errCh <- fmt.Errorf("status %s: %v", v.Record.Status, v.Record.Error)
					return
				}
				errCh <- nil
			}(e)
		}
		for range engines {
			if err := <-errCh; err != nil {
				t.Fatalf("k=%d: %v", k, err)
			}
		}
		d := time.Since(start)
		total := k * turns
		t.Logf("engines=%d wall=%v throughput=%.0f turns/s", k, d.Round(time.Millisecond), float64(total)/d.Seconds())

	}
}

// countingModel calls echo until the request holds turns tool results —
// deterministic per run whichever engine serves the call (fake's script
// is consumed by whichever run reaches it first).
type countingModel struct{ turns int }

func (m countingModel) Info() model.Info                 { return model.Info{Provider: "fake", Model: "fake"} }
func (m countingModel) Capabilities() model.Capabilities { return model.Capabilities{} }

func (m countingModel) Stream(ctx context.Context, req *model.Request) (model.Stream, error) {
	n := 0
	for _, msg := range req.Messages {
		for _, b := range msg.Content {
			if b.Type == schema.BlockToolResult {
				n++
			}
		}
	}
	var step fake.Step
	if n >= m.turns {
		step = fake.Step{Message: textMsg("done")}
	} else {
		step = fake.Step{Message: toolMsg(fmt.Sprintf("c%d", n), "echo", json.RawMessage(`{"text":"x"}`))}
	}
	return fake.New(fake.Config{Steps: []fake.Step{step}}).Stream(ctx, req)
}

// multiStore opens a shared PG schema and returns a constructor of
// per-engine stores on it (false when there is no PG DSN).
func multiStore(t *testing.T) (func() store.Store, bool) {
	t.Helper()
	dsn := os.Getenv("THREADS3_PG_DSN")
	if dsn == "" {
		return nil, false
	}
	ctx := context.Background()
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	schemaName := "t3_" + hex.EncodeToString(b[:])
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Skipf("pg connect: %v", err)
	}
	if _, err := admin.Exec(ctx, `CREATE SCHEMA `+schemaName); err != nil {
		admin.Close(ctx)
		t.Fatalf("create schema: %v", err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), `DROP SCHEMA `+schemaName+` CASCADE`)
		admin.Close(context.Background())
	})
	return func() store.Store {
		cfg, err := pgxpool.ParseConfig(dsn)
		if err != nil {
			t.Fatal(err)
		}
		cfg.ConnConfig.RuntimeParams["search_path"] = schemaName
		st, err := postgres.OpenConfig(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { st.Close() })
		return st
	}, true
}
