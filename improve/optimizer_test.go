package improve_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/threads3/threads3/assets"
	"github.com/threads3/threads3/improve"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

func messageEntry(t *testing.T, id, parent string, role schema.Role, text string) log.Entry {
	t.Helper()
	e := log.Message.MustNew(schema.Message{Role: role, Content: []schema.Block{{Type: schema.BlockText, Text: text}}})
	e.ID, e.Parent, e.Time = id, parent, time.Now()
	return e
}

func TestBuiltInOptimizers(t *testing.T) {
	entries := []log.Entry{
		messageEntry(t, "u", "", schema.RoleUser, "how do i export?"),
		messageEntry(t, "a", "u", schema.RoleAssistant, "use the export button"),
	}
	signals := []improve.Signal{
		{Kind: improve.SignalPositive, Thread: "t", Entry: "a", Weight: 2, Time: time.Now()},
		{Kind: improve.SignalToolError, Thread: "t", Entry: "e", Tool: "write_file", Text: "permission denied", Weight: 1, Time: time.Now()},
	}
	input := improve.ProposeInput{
		Agent:        "support",
		Signals:      signals,
		Trajectories: map[string][]log.Entry{"t": entries},
		Assets: map[string]assets.Asset{
			improve.AssetKey("prompt", "support/system"):              {Kind: "prompt", Name: "support/system", Data: []byte("base")},
			improve.AssetKey("tool_desc", "support/tools/write_file"): {Kind: "tool_desc", Name: "support/tools/write_file", Data: []byte("write")},
		},
	}
	ctx := context.Background()
	optimizers := []improve.Optimizer{improve.PromptRewriter{}, improve.ToolDescriber{}, improve.SkillDistiller{}, improve.FewShotSelector{}}
	seen := map[string]int{}
	for _, o := range optimizers {
		cs, err := o.Propose(ctx, input)
		if err != nil {
			t.Fatalf("%s: %v", o.Name(), err)
		}
		seen[o.Name()] = len(cs)
		for _, c := range cs {
			if err := c.Patch.Validate(); err != nil {
				t.Fatalf("%s invalid patch: %v", o.Name(), err)
			}
		}
	}
	for _, name := range []string{"prompt_rewriter", "tool_describer", "skill_distiller", "fewshot_selector"} {
		if seen[name] == 0 {
			t.Fatalf("%s produced no candidate: %v", name, seen)
		}
	}
	skill, err := improve.SkillDistiller{}.Propose(ctx, input)
	if err != nil || len(skill) != 1 {
		t.Fatalf("skill %v %+v", err, skill)
	}
	out, err := skill[0].Patch.Apply(nil)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "how do i export?") || !strings.Contains(string(out), "use the export button") {
		t.Fatalf("distilled content %q", out)
	}
}
