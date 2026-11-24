// Hybrid RAG + Evals: index documents with rag.Index, give an agent
// hybrid search (BM25 + RRF), and score it with agentkit/evals.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/evals"
	"github.com/threads3/threads3/cookbook/internal/demo"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/kernel/kvstore"
	"github.com/threads3/threads3/rag"
)

func run(ctx context.Context, live bool, out io.Writer) error {
	ix := &rag.Index{Store: kvstore.NewMemory(nil)}
	_, err := ix.Add(ctx,
		rag.Document{ID: "durability", Title: "Durability", Text: "threads3 checkpoints every superstep and reconciles interrupted side effects."},
		rag.Document{ID: "sandboxes", Title: "Sandboxes", Text: "Local execution uses Seatbelt on macOS and bubblewrap on Linux."},
	)
	if err != nil {
		return err
	}
	m := demo.Model(live,
		fake.Call("search_documents", map[string]any{"query": "macOS sandbox"}),
		fake.Reply("On macOS, threads3 isolates local execution with Seatbelt."),
	)
	a, err := agentkit.New(m,
		agentkit.WithTools(rag.SearchTool(ix, rag.ToolConfig{Hybrid: true})),
		agentkit.WithSystemPrompt("Use search_documents to answer questions accurately."),
	)
	if err != nil {
		return err
	}
	runner := evals.Runner{
		Agent:   a,
		Graders: []evals.Grader{evals.Contains("")},
		PassK:   1,
	}
	report := runner.Run(ctx, []evals.Case{
		{ID: "macos-sandbox", Prompt: "How does threads3 isolate local execution on macOS?", Expected: "Seatbelt"},
	})
	fmt.Fprintf(out, "pass_rate=%.0f%% passed=%d/%d\n", report.PassAtK*100, report.PassedCases, report.TotalCases)
	return nil
}

func main() {
	live := flag.Bool("live", false, "use a real provider")
	flag.Parse()
	if err := run(context.Background(), *live, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
