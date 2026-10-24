// Package grade scores research eval attempts: the notebook/report must
// pass research.Check, and the task's expectations (facts mentioned,
// conflicts marked contested, gaps marked unverified, source reuse)
// must hold.
package grade

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/threads3/framework/research"
)

// Expect is a task's expectation block.
type Expect struct {
	MustMention    []string `json:"must_mention"`
	MustContest    []string `json:"must_contest"`
	MustUnverified []string `json:"must_unverified"`
	// MaxNewSources bounds sources added in this attempt (incremental
	// tasks); nil means unbounded.
	MaxNewSources *int `json:"max_new_sources"`
}

// Task is one research eval task.
type Task struct {
	ID         string `json:"id"`
	Category   string `json:"category"`
	Question   string `json:"question"`
	After      string `json:"after"`
	MaxTurns   int    `json:"max_turns"`
	TimeoutSec int    `json:"timeout_sec"`
	Expect     Expect `json:"expect"`
	Dir        string `json:"-"`
}

// Corpus returns the task's corpus directory.
func (t Task) Corpus() string { return filepath.Join(t.Dir, "corpus") }

// Load reads <dir>/*/task.json.
func Load(dir string) ([]Task, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*", "task.json"))
	if err != nil {
		return nil, err
	}
	var out []Task
	for _, p := range paths {
		b, err := os.ReadFile(p)
		if err != nil {
			return nil, err
		}
		var t Task
		if err := json.Unmarshal(b, &t); err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
		t.Dir = filepath.Dir(p)
		if t.MaxTurns == 0 {
			t.MaxTurns = 40
		}
		if t.TimeoutSec == 0 {
			t.TimeoutSec = 900
		}
		out = append(out, t)
	}
	return out, nil
}

// Grade checks the notebook in dir. sourcesBefore is the source count
// before the attempt (for MaxNewSources). It returns pass and the list
// of problems.
func Grade(dir string, e Expect, sourcesBefore int) (bool, []string) {
	probs, err := research.Check(dir)
	if err != nil {
		return false, []string{err.Error()}
	}
	body, _ := research.ReportBody(dir)
	low := strings.ToLower(body)
	for _, k := range e.MustMention {
		if !strings.Contains(low, strings.ToLower(k)) {
			probs = append(probs, fmt.Sprintf("report does not mention %q", k))
		}
	}
	nb, err := research.Load(dir)
	if err != nil {
		return false, append(probs, err.Error())
	}
	hasClaim := func(status, kw string) bool {
		for _, c := range nb.Claims {
			if c.Status == status && strings.Contains(strings.ToLower(c.Text), strings.ToLower(kw)) {
				return true
			}
		}
		return false
	}
	for _, k := range e.MustContest {
		if !hasClaim(research.StatusContested, k) {
			probs = append(probs, fmt.Sprintf("no contested claim about %q", k))
		}
	}
	for _, k := range e.MustUnverified {
		if !hasClaim(research.StatusUnverified, k) {
			probs = append(probs, fmt.Sprintf("no unverified claim about %q", k))
		}
	}
	if e.MaxNewSources != nil {
		if added := len(nb.Sources) - sourcesBefore; added > *e.MaxNewSources {
			probs = append(probs, fmt.Sprintf("added %d new sources, expected at most %d (existing research should be reused)", added, *e.MaxNewSources))
		}
	}
	return len(probs) == 0, probs
}
