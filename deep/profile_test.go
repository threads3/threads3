package deep_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
)

func TestHarnessProfiles(t *testing.T) {
	deep.RegisterProfile("acme", deep.Profile{PromptSuffix: "Be terse.", ExcludedTools: []string{"delete"}, NoGeneralPurpose: true})
	if err := deep.LoadProfiles(strings.NewReader(`{"acme:big-1": {"prompt_suffix": "Think step by step.", "tool_descriptions": {"ls": "LIST IT"}, "excluded_middleware": ["todo_list", "filesystem"]}}`)); err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{Info: model.Info{Provider: "acme", Model: "big-1"}, Steps: []fake.Step{text("x")}})
	a, err := deep.New(m, deep.InMemory())
	if err != nil {
		t.Fatal(err)
	}
	a.Run(ctx, "q")
	req := m.Requests()[0]
	var names []string
	desc := ""
	for _, d := range req.Tools {
		names = append(names, d.Name)
		if d.Name == "ls" {
			desc = d.Description
		}
	}
	if !strings.HasSuffix(req.System, "Think step by step.") || strings.Contains(req.System, "## Planning") {
		t.Fatalf("system: %q", req.System)
	}
	if slices.Contains(names, "delete") || slices.Contains(names, "todo_write") || slices.Contains(names, "task") || desc != "LIST IT" || !slices.Contains(names, "read_file") {
		t.Fatalf("tools %v, ls desc %q", names, desc)
	}
}

// An agent's own registry is used instead of the process-wide one, and
// does not leak into other agents.
func TestInstanceProfiles(t *testing.T) {
	ps := deep.NewProfiles()
	ps.Register("solo", deep.Profile{PromptSuffix: "Only for this agent."})
	deep.RegisterProfile("solo", deep.Profile{PromptSuffix: "Process-wide."})
	run := func(opts ...deep.Option) string {
		m := fake.New(fake.Config{Info: model.Info{Provider: "solo", Model: "m"}, Steps: []fake.Step{text("x")}})
		a, err := deep.New(m, append([]deep.Option{deep.InMemory()}, opts...)...)
		if err != nil {
			t.Fatal(err)
		}
		a.Run(ctx, "q")
		return m.Requests()[0].System
	}
	if sys := run(deep.WithProfiles(ps)); !strings.HasSuffix(sys, "Only for this agent.") || strings.Contains(sys, "Process-wide.") {
		t.Fatalf("own registry: %q", sys)
	}
	if sys := run(); !strings.HasSuffix(sys, "Process-wide.") {
		t.Fatalf("default registry: %q", sys)
	}
	if sys := run(deep.WithProfiles(deep.NewProfiles())); strings.Contains(sys, "Process-wide.") {
		t.Fatalf("an empty registry used the global one: %q", sys)
	}
}

// A sub-agent's own model selects its profile (suffix, base prompt,
// settings); the main profile re-prompts the general-purpose sub-agent
// and adds base instructions after the caller's.
func TestProfilesReachSubAgents(t *testing.T) {
	ps := deep.NewProfiles()
	temp := 0.1
	ps.Register("mainp", deep.Profile{BaseSystemPrompt: "Main base.", GeneralPurpose: &deep.GeneralPurposeProfile{SystemPrompt: "GP prompt."},
		Settings: &deep.ProfileSettings{Temperature: &temp, MaxOutputTokens: 500}})
	ps.Register("subp", deep.Profile{PromptSuffix: "Sub suffix.", BaseSystemPrompt: "Sub base."})
	ps.Register("subp:special", deep.Profile{Settings: &deep.ProfileSettings{MaxOutputTokens: 77}})
	child := fake.New(fake.Config{Info: model.Info{Provider: "subp", Model: "special"}, Steps: []fake.Step{text("child report")}})
	m := fake.New(fake.Config{Info: model.Info{Provider: "mainp", Model: "m"}, Steps: []fake.Step{
		call("t1", "task", `{"description":"do it","subagent_type":"analyst"}`),
		call("t2", "task", `{"description":"research","subagent_type":"general-purpose"}`),
		text("gp report"), text("done")}})
	a, err := deep.New(m, deep.InMemory(), deep.WithProfiles(ps), deep.WithSystemPrompt("Caller."),
		deep.WithSubAgents(deep.SubAgent{Name: "analyst", Description: "a", SystemPrompt: "Authored.", Model: child}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", agentkit.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	main := m.Requests()[0]
	if !strings.HasPrefix(main.System, "Caller.\n\nMain base.") || main.MaxOutputTokens != 500 || main.Temperature == nil || *main.Temperature != 0.1 {
		t.Fatalf("main request: %q max %d temp %v", main.System, main.MaxOutputTokens, main.Temperature)
	}
	sub := child.Requests()[0]
	if !strings.HasPrefix(sub.System, "Sub base.") || strings.Contains(sub.System, "Authored.") || !strings.HasSuffix(sub.System, "Sub suffix.") || sub.MaxOutputTokens != 77 {
		t.Fatalf("sub-agent request: %q max %d", sub.System, sub.MaxOutputTokens)
	}
	// the general-purpose sub-agent runs on the main model (third request)
	gp := m.Requests()[2]
	if !strings.HasPrefix(gp.System, "GP prompt.") {
		t.Fatalf("general-purpose prompt: %q", gp.System)
	}
}
