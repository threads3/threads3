package deep_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
)

func hostWith(models map[string]model.Model) deep.Host {
	return deep.Host{Models: func(n string) (model.Model, error) {
		if m, ok := models[n]; ok {
			return m, nil
		}
		return nil, fmt.Errorf("no model %q", n)
	}}
}

// hostCompaction stands in for a host's context management.
type hostCompaction struct{}

func (hostCompaction) Name() string                                         { return "host_compaction" }
func (hostCompaction) BeforeModel(context.Context, *agentkit.Context) error { return nil }

func names(ms []agentkit.Middleware) []string {
	var out []string
	for _, m := range ms {
		out = append(out, m.Name())
	}
	return out
}

// A definition runs as a library agent: its instructions, declared
// sub-agents (on their own model) and policy.
func TestFromDefinitionRunsTheDefinition(t *testing.T) {
	lead := fake.New(fake.Config{Steps: []fake.Step{call("c1", "task", `{"description":"review","subagent_type":"critic"}`), text("done")}})
	critic := fake.New(fake.Config{Steps: []fake.Step{text("looks fine")}})
	def := agent.Definition{Name: "lead", Model: "lead", Instructions: "You lead the review.", Policy: policy.Config{Mode: policy.ModeFullAuto},
		SubAgents: []agent.SubAgent{{Name: "critic", Description: "reviews drafts", SystemPrompt: "You critique.", Model: "critic"}}, NoGeneralPurpose: true}
	a, err := deep.FromDefinition(def, hostWith(map[string]model.Model{"lead": lead, "critic": critic}))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if out, err := a.Run(ctx, "review the plan"); err != nil || out != "done" {
		t.Fatalf("run: %q %v", out, err)
	}
	req := lead.Requests()[0]
	if !strings.Contains(req.System, "You lead the review.") || !strings.Contains(req.System, "critic") || strings.Contains(req.System, "general-purpose") {
		t.Fatalf("system: %.400s", req.System)
	}
	if got := critic.Requests(); len(got) != 1 || !strings.Contains(got[0].System, "You critique.") {
		t.Fatalf("critic requests: %d", len(got))
	}
}

// Without host gating the definition's policy decides every call of the
// agent and of its sub-agents: suggest mode pauses writes for approval.
func TestFromDefinitionEnforcesThePolicy(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("c1", "task", `{"description":"write it","subagent_type":"writer"}`),
		call("s1", "write_file", `{"file_path":"/a.md","content":"x"}`),
		text("written"), text("done")}})
	def := agent.Definition{Name: "lead", Policy: policy.Config{Mode: policy.ModeSuggest}, NoGeneralPurpose: true,
		SubAgents: []agent.SubAgent{{Name: "writer", Description: "writes files"}}}
	a, err := deep.FromDefinition(def, hostWith(map[string]model.Model{"": m}))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	r, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	// task is read-only: only the sub-agent's write_file pauses (nested)
	var asked []string
	for i := 0; len(r.Interrupts) > 0 && i < 4; i++ {
		for _, req := range agentkit.Requests(r) {
			asked = append(asked, req.Tool)
			for _, n := range req.Nested {
				asked = append(asked, n.Tool)
			}
		}
		if r, err = a.Invoke(ctx, "t", agentkit.ApproveAll(r)); err != nil {
			t.Fatal(err)
		}
	}
	if got := strings.Join(asked, ","); got != "task,write_file" || r.Messages[len(r.Messages)-1].Content[0].Text != "done" {
		t.Fatalf("asked %s, interrupts %d", got, len(r.Interrupts))
	}
}

// The engine's strategies (host compaction and gating) leave out the
// main agent's summarization and the policy gate; Harnesses serves
// exactly that assembly.
func TestAssembleWithEngineStrategies(t *testing.T) {
	h := hostWith(map[string]model.Model{"a": fake.New(fake.Config{})})
	def := agent.Definition{Name: "d", Model: "a", Memory: []string{"/AGENTS.md"}}
	lib, err := deep.Assemble(def, h)
	if err != nil {
		t.Fatal(err)
	}
	defer lib.Close()
	for _, want := range []string{"summarization", "policy", "budget", "memory"} {
		if !slices.Contains(names(lib.Middleware), want) {
			t.Fatalf("library stack lacks %s: %v", want, names(lib.Middleware))
		}
	}
	eh := h
	eh.Compaction, eh.Gates = hostCompaction{}, true
	eng, err := deep.Assemble(def, eh)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	host := deep.NewHarnesses(eh)
	defer host.Close()
	if got, want := names(host.Middleware(def)), names(eng.Middleware); !slices.Equal(got, want) {
		t.Fatalf("Harnesses %v, Assemble %v", got, want)
	}
	for _, no := range []string{"summarization", "policy", "budget"} {
		if slices.Contains(names(eng.Middleware), no) {
			t.Fatalf("engine stack has %s: %v", no, names(eng.Middleware))
		}
	}
	if !slices.Contains(names(eng.Middleware), "host_compaction") {
		t.Fatalf("host compaction not in the stack: %v", names(eng.Middleware))
	}
	// a plain definition gets the host's context management alone
	plain, err := deep.Assemble(agent.Definition{Name: "p", Model: "a"}, eh)
	if err != nil {
		t.Fatal(err)
	}
	defer plain.Close()
	if got := names(plain.Middleware); !slices.Equal(got, []string{"host_compaction"}) {
		t.Fatalf("plain stack: %v", got)
	}
	if _, err := deep.Assemble(agent.Definition{Name: "x", Agent: "ghost"}, h); err == nil || !strings.Contains(err.Error(), "ghost") {
		t.Fatalf("unregistered code agent: %v", err)
	}
}
