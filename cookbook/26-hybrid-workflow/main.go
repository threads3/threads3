// Hybrid workflow: a durable graph mixing fixed steps with autonomous
// agents — compute normalizes the input, an agent node researches it,
// a model node renders a structured verdict, and a conditional edge
// loops back to the agent until the verdict passes (MaxVisits=3).
// Fake model by default; -live uses OpenRouter when OPENROUTER_API_KEY
// (or OPENAI_API_KEY) is set.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/cookbook/internal/demo"
	"github.com/threads3/threads3/graph"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/local"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/runtime"
)

const verdictSchema = `{
  "type": "object",
  "required": ["pass", "notes"],
  "properties": {
    "pass":  {"type": "boolean"},
    "notes": {"type": "string"}
  }
}`

func buildGraph() graph.Graph {
	return graph.New("hybrid", "1").
		State("topic", "").
		State("report", "").
		State("verdict", "").
		// Fixed step: normalize the raw input into a research topic.
		Compute("normalize", "normalize", "topic",
			graph.Edge{To: "research"}).
		// Autonomous step: a sub-agent produces a report (≤3 visits).
		Agent("research", "general",
			"Research this topic and write a short factual report: {{topic}}",
			"report", graph.Edge{To: "judge"}).
		// Structured step: judge the report against a JSON schema;
		// a rejected verdict loops back to research.
		Model("judge",
			"Review this report for completeness and accuracy:\n{{report}}",
			"verdict", json.RawMessage(verdictSchema),
			graph.Edge{To: graph.END,
				When: &graph.Cond{Key: "verdict.pass", Op: "truthy"}},
			graph.Edge{To: "research"}).
		MaxVisits("research", 3).
		// judge is on the same cycle: each retry revisits it too.
		MaxVisits("judge", 3).
		StartFrom("normalize").OutputKey("report").Build()
}

// normalize is the deterministic compute function.
func normalize(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
	var s string
	_ = json.Unmarshal(in["input"], &s)
	s = strings.Join(strings.Fields(s), " ")
	return json.Marshal(s)
}

func run(ctx context.Context, live bool, out io.Writer) error {
	ws, err := os.MkdirTemp("", "t326-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(ws)

	cli, err := local.Open(ctx, local.Config{
		Workspace: ws, NoMCP: true, NoHooks: true,
		Model: demo.Model(live,
			fake.Reply("report v1: threads3 is a durable Go agent framework"),
			fake.Reply(`{"pass":false,"notes":"missing storage details"}`),
			fake.Reply("report v2: threads3 is a durable Go agent framework "+
				"with SQLite/Postgres stores, approvals and crash recovery"),
			fake.Reply(`{"pass":true,"notes":"complete"}`)),
		Engine: runtime.Config{Graphs: map[string]graph.Graph{"hybrid": buildGraph()}, Funcs: map[string]graph.Func{"normalize": normalize}},
	})
	if err != nil {
		return err
	}
	defer cli.Close()

	def := agent.Definition{
		Name: "hybrid", Graph: "hybrid",
		Instructions: "You research topics and report back briefly in " +
			"plain text — answer directly, do not call tools.",
		Policy: policy.Config{Mode: policy.ModeFullAuto},
		Budget: agent.Budget{MaxTurns: 4}}
	ref, err := cli.Start(ctx, def, "   the threads3   agent framework ", "")
	if err != nil {
		return err
	}
	v, err := cli.WaitTerminal(ctx, ref.RunID)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "[%s]\n", v.Record.Status)
	if v.Record.Error != nil {
		fmt.Fprintf(out, "error: %s: %s\n", v.Record.Error.Code, v.Record.Error.Message)
	}
	if v.Graph != nil {
		fmt.Fprintf(out, "topic:   %s\n", v.Graph.State["topic"])
		fmt.Fprintf(out, "verdict: %s\n", v.Graph.State["verdict"])
	}
	fmt.Fprintf(out, "result: %s\n", v.Record.Result)
	return nil
}

func main() {
	live := flag.Bool("live", false, "use OpenRouter (needs key env)")
	flag.Parse()
	if err := run(context.Background(), *live, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
