package deep_test

import (
	"slices"
	"strings"
	"testing"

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
