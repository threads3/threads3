package sqlite_test

// Persistence-architecture comparison on one backend: the same SQLite
// store carries the thread either as kernel checkpoints (storesaver)
// or as a session log (WithSessionStore), so the only variable is the
// architecture — snapshots vs append-only.

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/integrations/store/sqlite"
	"github.com/threads3/threads3/kernel/checkpoint/storesaver"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/session"
	"github.com/threads3/threads3/tool"
)

func benchSteps(n int) []fake.Step {
	steps := make([]fake.Step, 0, n+1)
	for j := 0; j < n; j++ {
		steps = append(steps, fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
			Content: []schema.Block{{Type: schema.BlockText, Text: "Let me check that for you, one moment."},
				{Type: schema.BlockToolUse, ToolCallID: fmt.Sprintf("c%d", j), ToolName: "echo", Input: json.RawMessage(`{"q":"some query text"}`)}}}})
	}
	return append(steps, fake.Reply("done"))
}

func BenchmarkLongThreadPersisted(b *testing.B) {
	echo := tool.Func(tool.Spec{Name: "echo", Version: "1", Effect: tool.EffectReadOnly, Description: "echo"},
		func(_ context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("ok "+string(c.Input), false), nil
		})
	for _, arch := range []string{"checkpoint", "session"} {
		for _, n := range []int{50, 200} {
			b.Run(fmt.Sprintf("arch=%s/turns=%d", arch, n), func(b *testing.B) {
				dir := b.TempDir()
				run := func(i int) error {
					steps := benchSteps(n)
					st, err := sqlite.Open(fmt.Sprintf("%s/bench-%s-%d-%d.db", dir, arch, n, i))
					if err != nil {
						return err
					}
					defer st.Close()
					opts := []agentkit.Option{agentkit.WithTools(echo), agentkit.WithMaxSteps(4*n + 20)}
					switch arch {
					case "checkpoint":
						opts = append(opts, agentkit.WithCheckpointer(storesaver.New(st, "bench")))
					case "session":
						ss, serr := session.NewSQL(st.Writer(), session.SQLite, "bench")
						if serr != nil {
							return serr
						}
						opts = append(opts, agentkit.WithSessionStore(ss))
					}
					a, err := agentkit.New(fake.New(fake.Config{Steps: steps}), opts...)
					if err != nil {
						return err
					}
					res, err := a.Invoke(context.Background(), "", agentkit.Prompt("go"))
					if err != nil {
						return err
					}
					if res.Text() != "done" {
						return fmt.Errorf("text %q", res.Text())
					}
					return nil
				}
				if err := run(-1); err != nil { // warm the sql driver path once
					b.Fatal(err)
				}
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if err := run(i); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(b.Elapsed().Microseconds())/float64(b.N*n), "µs/turn")
			})
		}
	}
}
