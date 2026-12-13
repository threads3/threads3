package host_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/deep/host"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

var ctx = context.Background()

func text(s string) fake.Step {
	return fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
		Content: []schema.Block{{Type: schema.BlockText, Text: s}}}}
}

func call(id, name, input string) fake.Step {
	return fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
		Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: id, ToolName: name, Input: json.RawMessage(input)}}}}
}

func hostWith(models map[string]model.Model) host.Host {
	return host.Host{Models: func(n string) (model.Model, error) {
		if m, ok := models[n]; ok {
			return m, nil
		}
		return nil, fmt.Errorf("no model %q", n)
	}}
}

type hostCompaction struct{}

func (hostCompaction) Name() string { return "host_compaction" }

func names(ms []agent.Middleware) []string {
	var out []string
	for _, m := range ms {
		out = append(out, m.Name())
	}
	return out
}

func TestFromDefinitionRunsTheDefinition(t *testing.T) {
	lead := fake.New(fake.Config{Steps: []fake.Step{call("c1", "task", `{"description":"review","subagent_type":"critic"}`), text("done")}})
	critic := fake.New(fake.Config{Steps: []fake.Step{text("looks fine")}})
	def := agent.Definition{Name: "lead", Model: "lead", Instructions: "You lead the review.", Policy: policy.Config{Mode: policy.ModeFullAuto},
		SubAgents: []agent.SubAgent{{Name: "critic", Description: "reviews drafts", SystemPrompt: "You critique.", Model: "critic"}}, NoGeneralPurpose: true}
	a, err := host.FromDefinition(def, hostWith(map[string]model.Model{"lead": lead, "critic": critic}))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if out, err := a.Run(ctx, "review the plan"); err != nil || out.Text() != "done" {
		t.Fatalf("run: %q %v", out.Text(), err)
	}
	req := lead.Requests()[0]
	if !strings.Contains(req.System, "You lead the review.") || !strings.Contains(req.System, "critic") || strings.Contains(req.System, "general-purpose") {
		t.Fatalf("system: %.400s", req.System)
	}
	if got := critic.Requests(); len(got) != 1 || !strings.Contains(got[0].System, "You critique.") {
		t.Fatalf("critic requests: %d", len(got))
	}
}

func TestFromDefinitionEnforcesSubAgentResponseSchema(t *testing.T) {
	lead := fake.New(fake.Config{Steps: []fake.Step{call("c1", "task", `{"description":"review","subagent_type":"critic"}`), text("done")}})
	critic := fake.New(fake.Config{Steps: []fake.Step{text(`{"note":"unstructured"}`), text(`{"score": 8}`)}})
	def := agent.Definition{Name: "lead", Model: "lead", Instructions: "You lead the review.", Policy: policy.Config{Mode: policy.ModeFullAuto},
		SubAgents: []agent.SubAgent{{
			Name: "critic", Description: "reviews drafts", SystemPrompt: "You critique.", Model: "critic",
			ResponseSchema: json.RawMessage(`{"type":"object","required":["score"],"properties":{"score":{"type":"integer"}},"additionalProperties":false}`),
		}}, NoGeneralPurpose: true}
	a, err := host.FromDefinition(def, hostWith(map[string]model.Model{"lead": lead, "critic": critic}))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if out, err := a.Run(ctx, "review the plan"); err != nil || out.Text() != "done" {
		t.Fatalf("run: %q %v", out.Text(), err)
	}
	reqs := critic.Requests()
	if len(reqs) != 2 || !strings.Contains(reqs[0].Messages[0].Content[0].Text, `"required":["score"]`) {
		t.Fatalf("critic requests=%d first=%q", len(reqs), reqs[0].Messages[0].Content[0].Text)
	}
}

func TestGeneralPurposeResponseSchemaIsADeclaration(t *testing.T) {
	schemaJSON := json.RawMessage(`{"type":"object","required":["score"],"properties":{"score":{"type":"integer"}},"additionalProperties":false}`)
	// The same fake model is both parent and the unnamed general-purpose child.
	// Its call order therefore proves the complete delegation path: parent task,
	// malformed child answer, schema correction, canonical child answer, parent.
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("c1", "task", `{"description":"score the plan","subagent_type":"general-purpose"}`),
		text(`{"note":"unstructured"}`),
		text(`{"score": 6}`),
		text("done"),
	}})
	def := agent.Definition{Name: "lead", Policy: policy.Config{Mode: policy.ModeFullAuto},
		SubAgents: []agent.SubAgent{{Name: deep.GeneralPurpose, ResponseSchema: schemaJSON}}}
	a, err := host.FromDefinition(def, hostWith(map[string]model.Model{"": m}))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if out, err := a.Run(ctx, "review the plan"); err != nil || out.Text() != "done" {
		t.Fatalf("run: %q %v", out.Text(), err)
	}
	reqs := m.Requests()
	if len(reqs) != 4 || !strings.Contains(reqs[1].Messages[0].Content[0].Text, `"required":["score"]`) {
		t.Fatalf("requests=%d first child=%q", len(reqs), reqs[1].Messages[0].Content[0].Text)
	}

	bad := def
	bad.SubAgents = []agent.SubAgent{{Name: deep.GeneralPurpose, Background: true, ResponseSchema: schemaJSON}}
	if _, err := host.FromDefinition(bad, hostWith(map[string]model.Model{"": fake.New(fake.Config{})})); err == nil || !strings.Contains(err.Error(), "cannot declare a synchronous task response schema") {
		t.Fatalf("background schema err=%v", err)
	}
}

func TestHostedGeneralPurposeResponseSchemaKeepsDefaultInstructions(t *testing.T) {
	registered := json.RawMessage(`{"type":"object","required":["score"],"properties":{"score":{"type":"integer"}},"additionalProperties":false}`)
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("c1", "task", `{"description":"score the plan","subagent_type":"general-purpose"}`),
		text("done"),
	}})
	def := agent.Definition{Name: "lead", Policy: policy.Config{Mode: policy.ModeFullAuto},
		SubAgents: []agent.SubAgent{{Name: deep.GeneralPurpose, ResponseSchema: registered}}}
	h := hostWith(map[string]model.Model{"": m})
	var childDef agent.Definition
	h.Children = func(_ context.Context, _ tool.Call, child agent.Definition, _, _, _ string) tool.Result {
		childDef = child
		return tool.TextResult(`{"score":5}`, false)
	}
	a, err := host.FromDefinition(def, h)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if out, err := a.Run(ctx, "review the plan"); err != nil || out.Text() != "done" {
		t.Fatalf("run: %q %v", out.Text(), err)
	}
	if !strings.Contains(childDef.Instructions, "parent agent only sees your final message") {
		t.Fatalf("hosted child instructions=%q", childDef.Instructions)
	}
}

func TestFromDefinitionEnforcesThePolicy(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("c1", "task", `{"description":"write it","subagent_type":"writer"}`),
		call("s1", "write_file", `{"file_path":"/a.md","content":"x"}`),
		text("written"), text("done")}})
	def := agent.Definition{Name: "lead", Policy: policy.Config{Mode: policy.ModeSuggest}, NoGeneralPurpose: true,
		SubAgents: []agent.SubAgent{{Name: "writer", Description: "writes files"}}}
	a, err := host.FromDefinition(def, hostWith(map[string]model.Model{"": m}))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	r, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	var asked []string
	for i := 0; len(r.Pending) > 0 && i < 4; i++ {
		for _, req := range deep.Requests(r) {
			if slices.Contains(req.Allowed, deep.Respond) {
				t.Fatalf("default policy approval unexpectedly offers fabricated respond: %+v", req)
			}
			asked = append(asked, req.Tool)
			for _, n := range req.Nested {
				if slices.Contains(n.Allowed, deep.Respond) {
					t.Fatalf("default nested policy approval unexpectedly offers fabricated respond: %+v", n)
				}
				asked = append(asked, n.Tool)
			}
		}
		if r, err = a.Resume(ctx, "t", deep.ApproveAll(r)); err != nil {
			t.Fatal(err)
		}
	}
	if got := strings.Join(asked, ","); got != "task,write_file" || r.Messages[len(r.Messages)-1].Content[0].Text != "done" {
		t.Fatalf("asked %s, interrupts %d", got, len(r.Pending))
	}
}

func TestDefaultPolicyRejectsUnofferedRespondAnswer(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("w1", "write_file", `{"file_path":"/a.md","content":"x"}`),
		text("done")}})
	def := agent.Definition{Name: "lead", Policy: policy.Config{Mode: policy.ModeSuggest}, NoGeneralPurpose: true}
	a, err := host.FromDefinition(def, hostWith(map[string]model.Model{"": m}))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	r, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Pending) != 1 {
		t.Fatalf("pending %+v", r)
	}
	r, err = a.Resume(ctx, "t", map[string]any{r.Pending[0].Key: deep.Decision{Type: deep.Respond, Message: "fabricated success"}})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, message := range r.Messages {
		for _, block := range message.Content {
			if block.Type == schema.BlockToolResult && block.ToolCallID == "w1" {
				found = true
				if !block.IsError || len(block.Content) != 1 || !strings.Contains(block.Content[0].Text, "not allowed") {
					t.Fatalf("unoffered respond became %+v", block)
				}
			}
		}
	}
	if !found {
		t.Fatalf("missing write_file tool result: %+v", r.Messages)
	}
}

func TestAssembleWithEngineStrategies(t *testing.T) {
	h := hostWith(map[string]model.Model{"a": fake.New(fake.Config{})})
	def := agent.Definition{Name: "d", Model: "a", Memory: []string{"/AGENTS.md"}}
	lib, err := host.Assemble(def, h)
	if err != nil {
		t.Fatal(err)
	}
	defer lib.Close()
	for _, want := range []string{"context_pipeline", "policy", "budget", "memory"} {
		if !slices.Contains(names(lib.Middleware), want) {
			t.Fatalf("library stack lacks %s: %v", want, names(lib.Middleware))
		}
	}
	eh := h
	eh.Compaction, eh.Gates = hostCompaction{}, true
	eng, err := host.Assemble(def, eh)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	hs := host.NewHarnesses(eh)
	defer hs.Close()
	if got, want := names(hs.Middleware(def)), names(eng.Middleware); !slices.Equal(got, want) {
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
	plain, err := host.Assemble(agent.Definition{Name: "p", Model: "a"}, eh)
	if err != nil {
		t.Fatal(err)
	}
	defer plain.Close()
	if got := names(plain.Middleware); !slices.Equal(got, []string{"host_compaction"}) {
		t.Fatalf("plain stack: %v", got)
	}
	if _, err := host.Assemble(agent.Definition{Name: "x", Agent: "ghost"}, h); err == nil || !strings.Contains(err.Error(), "ghost") {
		t.Fatalf("unregistered code agent: %v", err)
	}
	if len(host.SubAgentTools()) == 0 {
		t.Fatal("SubAgentTools returned empty")
	}
}
