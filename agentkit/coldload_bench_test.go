package agentkit_test

// ColdInvoke: the production pattern — a thread that already has n turns
// of history gets one more invocation (a fresh agent process each time,
// so nothing is cached). Measures the per-invocation load cost scaling.
import (
	"context"
	"fmt"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/session"
)

func BenchmarkColdInvokeSession(b *testing.B) {
	for _, n := range []int{50, 200, 800} {
		b.Run(fmt.Sprintf("turns=%d", n), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				store := session.NewMemory()
				// build the history in one agent run (untimed)
				hist := make([]fake.Step, 0, n)
				for j := 0; j < n; j++ {
					hist = append(hist, fake.Step{Message: &schema.Message{Role: schema.RoleAssistant,
						Content: []schema.Block{{Type: schema.BlockText, Text: fmt.Sprintf("turn %d answer with a bit of text", j)}}}})
				}
				a, err := agentkit.New(fake.New(fake.Config{Steps: hist}), agentkit.WithSessionStore(store), agentkit.WithMaxSteps(4*n+20))
				if err != nil {
					b.Fatal(err)
				}
				for j := 0; j < n; j++ {
					if _, err := a.Invoke(context.Background(), "t", agentkit.Prompt(fmt.Sprintf("q%d", j))); err != nil {
						b.Fatal(err)
					}
				}
				// the cold invocation: fresh agent, same store
				a2, err := agentkit.New(fake.Script(fake.Reply("next")), agentkit.WithSessionStore(store))
				if err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
				res, err := a2.Invoke(context.Background(), "t", agentkit.Prompt("one more"))
				b.StopTimer()
				if err != nil || res.Text() != "next" {
					b.Fatalf("%v %q", err, res.Text())
				}
			}
			b.ReportMetric(float64(b.Elapsed().Microseconds())/float64(b.N), "µs/invoke")
		})
	}
}
