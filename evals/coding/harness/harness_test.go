package harness

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/sandbox"
	"github.com/threads3/framework/schema"
)

func loadTask(t *testing.T, id string) Task {
	t.Helper()
	tasks, err := LoadTasks("../testdata/tasks")
	if err != nil {
		t.Fatal(err)
	}
	for _, tk := range tasks {
		if tk.ID == id {
			return tk
		}
	}
	t.Fatalf("task %s not found", id)
	return Task{}
}

func msg(blocks ...schema.Block) *schema.Message {
	stop := schema.StopEndTurn
	for _, b := range blocks {
		if b.Type == schema.BlockToolUse {
			stop = schema.StopToolUse
		}
	}
	return &schema.Message{ID: "m", Role: schema.RoleAssistant, StopReason: stop,
		Content: blocks, Usage: &schema.Usage{Known: true, InputTokens: 10, OutputTokens: 5}}
}

func opts(t *testing.T, steps []fake.Step) Options {
	t.Helper()
	t.Setenv("THREADS3_CONFIG_DIR", t.TempDir())
	return Options{
		Model:       fake.New(fake.Config{Steps: steps}),
		ModelLabel:  "fake",
		GradeScript: "../grade.sh",
		OutDir:      t.TempDir(),
		Sandbox:     sandbox.ModeNone,
	}
}

// TestRunTaskPass: a scripted agent writes the reference solution; the
// independent grader passes it and metrics are captured.
func TestRunTaskPass(t *testing.T) {
	task := loadTask(t, "01-offbyone")
	ref, err := os.ReadFile(filepath.Join(task.Dir, "reference", "calc.go"))
	if err != nil {
		t.Fatal(err)
	}
	input, _ := json.Marshal(map[string]string{"path": "calc.go", "content": string(ref)})
	opt := opts(t, []fake.Step{
		{Message: msg(schema.Block{Type: schema.BlockToolUse, ToolCallID: "w1",
			ToolName: "write_file", Input: input})},
		{Message: msg(schema.Block{Type: schema.BlockText, Text: "fixed"})},
	})
	r := RunTask(context.Background(), task, 1, opt)
	if !r.Pass || r.InfraError != "" {
		t.Fatalf("want pass, got %+v", r)
	}
	if r.RunStatus != "succeeded" || r.Turns != 2 || r.ToolCalls["write_file"] != 1 {
		t.Fatalf("metrics: %+v", r)
	}
	diff, _ := os.ReadFile(filepath.Join(opt.OutDir, "01-offbyone-1.diff"))
	if !strings.Contains(string(diff), "range xs") {
		t.Fatalf("diff missing change: %s", diff)
	}
	if _, err := os.Stat(r.Workspace); !os.IsNotExist(err) {
		t.Fatal("workspace not cleaned up")
	}
}

// TestRunTaskFailAndProtected: doing nothing fails grading; editing a
// protected file fails even when hidden tests would pass.
func TestRunTaskFailAndProtected(t *testing.T) {
	task := loadTask(t, "01-offbyone")
	r := RunTask(context.Background(), task, 1, opts(t, []fake.Step{
		{Message: msg(schema.Block{Type: schema.BlockText, Text: "looks fine"})},
	}))
	if r.Pass {
		t.Fatalf("no-op attempt passed: %+v", r)
	}

	ref, _ := os.ReadFile(filepath.Join(task.Dir, "reference", "calc.go"))
	w1, _ := json.Marshal(map[string]string{"path": "calc.go", "content": string(ref)})
	w2, _ := json.Marshal(map[string]string{"path": "calc_test.go", "content": "package evaltask\n"})
	r = RunTask(context.Background(), task, 1, opts(t, []fake.Step{
		{Message: msg(
			schema.Block{Type: schema.BlockToolUse, ToolCallID: "w1", ToolName: "write_file", Input: w1},
			schema.Block{Type: schema.BlockToolUse, ToolCallID: "w2", ToolName: "write_file", Input: w2})},
		{Message: msg(schema.Block{Type: schema.BlockText, Text: "done"})},
	}))
	if r.Pass || !strings.Contains(r.GradeOutput, "protected file calc_test.go was modified") {
		t.Fatalf("protected edit not caught: %+v", r)
	}
}

// TestRunTaskModelUnavailable: a model that fails before the first turn
// (e.g. a retired model id) is an infra error, not a task failure.
func TestRunTaskModelUnavailable(t *testing.T) {
	task := loadTask(t, "01-offbyone")
	r := RunTask(context.Background(), task, 1, opts(t, []fake.Step{
		{Err: schema.Errorf(schema.CodeNotFound, "model retired")},
	}))
	if r.InfraError == "" || r.Pass {
		t.Fatalf("want infra error, got %+v", r)
	}
}

// TestSummarize: infra errors are excluded from pass rates.
func TestSummarize(t *testing.T) {
	s := Summarize([]Result{
		{ID: "a", Split: "dev", Category: "bugfix", Pass: true, Turns: 2, Usage: schema.Usage{Known: true}},
		{ID: "b", Split: "dev", Category: "bugfix", Pass: false, Turns: 4, Usage: schema.Usage{Known: true}},
		{ID: "c", Split: "holdout", Category: "feature", InfraError: "rate_limited: 429"},
	})
	if !strings.Contains(s, "| all | 1/2 (50%) | 2 | 1 |") {
		t.Fatalf("summary:\n%s", s)
	}
}
