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
	"os"
	"path/filepath"
	"strings"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/cookbook/internal/demo"
	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/local"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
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

func text(s string) *schema.Message {
	return &schema.Message{ID: "m", Role: schema.RoleAssistant,
		StopReason: schema.StopEndTurn,
		Content:    []schema.Block{{Type: schema.BlockText, Text: s}},
		Usage:      &schema.Usage{Known: true}}
}

func main() {
	live := flag.Bool("live", false, "use OpenRouter (needs key env)")
	flag.Parse()
	ws := filepath.Join(os.TempDir(), "t3-cookbook-26")
	cli, err := local.Open(context.Background(), local.Config{
		Workspace: ws, Model: demo.Model(*live,
			fake.Step{Message: text("report v1: threads3 is a durable Go agent framework")},
			fake.Step{Message: text(`{"pass":false,"notes":"missing storage details"}`)},
			fake.Step{Message: text("report v2: threads3 is a durable Go agent framework " +
				"with SQLite/Postgres stores, approvals and crash recovery")},
			fake.Step{Message: text(`{"pass":true,"notes":"complete"}`)}), Engine: runtime.Config{Graphs: map[string]graph.Graph{"hybrid": buildGraph()}, Funcs: map[string]graph.Func{"normalize": normalize}},
	})
	if err != nil {
		panic(err)
	}
	defer cli.Close()

	def := agent.Definition{
		Name: "hybrid", Graph: "hybrid",
		Instructions: "You research topics and report back briefly in " +
			"plain text — answer directly, do not call tools.",
		Policy: policy.Config{Mode: policy.ModeFullAuto},
		Budget: agent.Budget{MaxTurns: 4}}
	ref, err := cli.Start(context.Background(), def,
		"   the threads3   agent framework ", "")
	if err != nil {
		panic(err)
	}
	v, err := cli.WaitTerminal(context.Background(), ref.RunID)
	if err != nil {
		panic(err)
	}
	fmt.Printf("[%s]\n", v.Record.Status)
	if v.Record.Error != nil {
		fmt.Printf("error: %s: %s\n", v.Record.Error.Code, v.Record.Error.Message)
	}
	if v.Graph != nil {
		fmt.Printf("topic:   %s\n", v.Graph.State["topic"])
		fmt.Printf("verdict: %s\n", v.Graph.State["verdict"])
	}
	fmt.Printf("result: %s\n", v.Record.Result)
}
