package grade

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/threads3/framework/research"
	"github.com/threads3/framework/tool"
)

// run drives the research tools directly (a scripted "agent") so the
// grader can be validated without a model.
func run(t *testing.T, ws, corpus string, steps [][2]any) {
	t.Helper()
	tools := map[string]tool.Tool{}
	for _, tl := range research.Tools(research.Config{Corpus: corpus}) {
		tools[tl.Spec().Name] = tl
	}
	for _, s := range steps {
		b, _ := json.Marshal(s[1])
		r, err := tools[s[0].(string)].Execute(context.Background(), tool.Call{Workdir: ws, Input: b})
		if err != nil {
			t.Fatal(err)
		}
		if r.IsError {
			t.Fatalf("%s: %s", s[0], r.Content[0].Text)
		}
	}
}

func task(t *testing.T, id string) Task {
	t.Helper()
	ts, err := Load("../testdata/tasks")
	if err != nil {
		t.Fatal(err)
	}
	for _, tk := range ts {
		if tk.ID == id {
			return tk
		}
	}
	t.Fatalf("no task %s", id)
	return Task{}
}

// TestReferenceSolutions: a correct scripted research run passes each
// task's grading; an incomplete one fails with the expected reason.
func TestReferenceSolutions(t *testing.T) {
	r2 := task(t, "r2-conflict")
	ws := t.TempDir()
	run(t, ws, r2.Corpus(), [][2]any{
		{"research_fetch", map[string]any{"locator": "corpus:corvane-press.md"}},
		{"research_fetch", map[string]any{"locator": "corpus:corvane-registry.md"}},
		{"research_add_evidence", map[string]any{"source_id": "S1", "quote": "Corvane Systems was founded in 2009"}},
		{"research_add_evidence", map[string]any{"source_id": "S2", "quote": "was incorporated on 14 March 2011"}},
		{"research_add_evidence", map[string]any{"source_id": "S1", "quote": "The company's main product is Halyard"}},
		{"research_add_claim", map[string]any{"text": "The founding year is disputed: 2009 vs 2011.", "evidence_ids": []string{"E1", "E2"}, "status": "contested"}},
		{"research_add_claim", map[string]any{"text": "Its main product is Halyard.", "evidence_ids": []string{"E3"}, "status": "supported"}},
		{"research_write_report", map[string]any{"markdown": "Corvane's main product is Halyard [C2].\n\nSources disagree on the founding year: the press kit says 2009 [E1] while the registry shows incorporation in 2011 [E2] [C1]."}},
	})
	if ok, probs := Grade(filepath.Join(ws, "research"), r2.Expect, 0); !ok {
		t.Fatalf("reference r2 failed: %v", probs)
	}

	// Picking one year and not marking the conflict fails.
	ws2 := t.TempDir()
	run(t, ws2, r2.Corpus(), [][2]any{
		{"research_fetch", map[string]any{"locator": "corpus:corvane-press.md"}},
		{"research_add_evidence", map[string]any{"source_id": "S1", "quote": "Corvane Systems was founded in 2009"}},
		{"research_add_claim", map[string]any{"text": "Founded in 2009.", "evidence_ids": []string{"E1"}, "status": "supported"}},
		{"research_write_report", map[string]any{"markdown": "Corvane was founded in 2009 [C1] and makes Halyard."}},
	})
	ok, probs := Grade(filepath.Join(ws2, "research"), r2.Expect, 0)
	if ok || !strings.Contains(strings.Join(probs, "|"), `no contested claim about "found"`) {
		t.Fatalf("incomplete r2 graded %v %v", ok, probs)
	}

	// Incremental: adding a new source when none was needed fails.
	r4 := task(t, "r4-incremental")
	n := 0
	r4.Expect.MaxNewSources = &n
	ws3 := t.TempDir()
	run(t, ws3, filepath.Join(r4.Dir, "..", "r1-synthesis", "corpus"), [][2]any{
		{"research_fetch", map[string]any{"locator": "corpus:mirren-history.md"}},
		{"research_add_evidence", map[string]any{"source_id": "S1", "quote": "first surveyed in 1874 by Ilse Brandt"}},
		{"research_add_evidence", map[string]any{"source_id": "S1", "quote": "the first depth estimate of about 250 metres"}},
		{"research_add_claim", map[string]any{"text": "Surveyed 1874; first estimate 250 m.", "evidence_ids": []string{"E1", "E2"}, "status": "supported"}},
		{"research_write_report", map[string]any{"markdown": "First surveyed in 1874, estimating about 250 m [C1]."}},
	})
	if ok, probs := Grade(filepath.Join(ws3, "research"), r4.Expect, 1); !ok {
		t.Fatalf("reuse case failed: %v", probs)
	}
	if ok, _ := Grade(filepath.Join(ws3, "research"), r4.Expect, 0); ok {
		t.Fatal("a new source counted as reuse")
	}
}
