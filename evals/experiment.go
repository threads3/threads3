package evals

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/threads3/threads3/internal/id"
)

// Config configures one experiment run.
type Config struct {
	Dataset     Dataset
	Target      Target
	Evaluators  []Evaluator
	Concurrency int
	Repeats     int
	// Metadata records the target/model/prompt/middleware revision being
	// evaluated. It is opaque to Run and preserved in Experiment.
	Metadata map[string]string
}

// Experiment is one completed Dataset × Target × Evaluators run.
type Experiment struct {
	ID         string            `json:"id"`
	StartedAt  time.Time         `json:"started_at"`
	FinishedAt time.Time         `json:"finished_at"`
	Evaluators []string          `json:"evaluators"`
	Repeats    int               `json:"repeats"`
	Metadata   map[string]string `json:"metadata,omitempty"`
	Cases      []CaseRun         `json:"cases"`
	Summary    ExperimentSummary `json:"summary"`
}

// CaseRun is one repeat of one dataset case.
type CaseRun struct {
	Case      Case             `json:"case"`
	Repeat    int              `json:"repeat"`
	Result    Result           `json:"result,omitempty"`
	Error     string           `json:"error,omitempty"`
	LatencyMS int64            `json:"latency_ms"`
	Scores    map[string]Score `json:"scores"`
}

// ExperimentSummary aggregates scores, cost and latency.
type ExperimentSummary struct {
	ScoreMeans     map[string]float64 `json:"score_means"`
	ScoreVariances map[string]float64 `json:"score_variances,omitempty"`
	MeanScore      float64            `json:"mean_score"`
	TotalCostUSD   float64            `json:"total_cost_usd,omitempty"`
	CostKnown      bool               `json:"cost_known"`
	LatencyP50MS   int64              `json:"latency_p50_ms"`
	LatencyP95MS   int64              `json:"latency_p95_ms"`
	Runs           int                `json:"runs"`
	Errors         int                `json:"errors"`
}

// Run executes cfg. Target sessions are independent for every repeat, so
// targets may be evaluated concurrently. Results are sorted deterministically
// by dataset order and repeat.
func Run(ctx context.Context, cfg Config) (Experiment, error) {
	runStarted := time.Now().UTC()
	if len(cfg.Dataset.Cases) == 0 {
		return Experiment{}, errors.New("evals: empty dataset")
	}
	if cfg.Target == nil {
		return Experiment{}, errors.New("evals: nil target")
	}
	if len(cfg.Evaluators) == 0 {
		return Experiment{}, errors.New("evals: no evaluators")
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 4
	}
	if cfg.Repeats <= 0 {
		cfg.Repeats = 1
	}
	names := make([]string, len(cfg.Evaluators))
	seen := map[string]bool{}
	for i, ev := range cfg.Evaluators {
		if ev == nil || ev.Name() == "" {
			return Experiment{}, errors.New("evals: evaluator without a name")
		}
		if seen[ev.Name()] {
			return Experiment{}, fmt.Errorf("evals: duplicate evaluator %q", ev.Name())
		}
		seen[ev.Name()] = true
		names[i] = ev.Name()
	}
	type job struct{ caseIndex, repeat int }
	jobs := make(chan job)
	runs := make([]CaseRun, len(cfg.Dataset.Cases)*cfg.Repeats)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstErr error
	worker := func() {
		defer wg.Done()
		for j := range jobs {
			c := cfg.Dataset.Cases[j.caseIndex]
			cr := CaseRun{Case: c, Repeat: j.repeat, Scores: map[string]Score{}}
			started := time.Now()
			sess, err := cfg.Target.NewSession(ctx)
			var res Result
			if err == nil {
				res, err = sess.Send(ctx, c.Input)
			}
			cr.LatencyMS = time.Since(started).Milliseconds()
			cr.Result = res
			if err != nil && !errors.Is(err, context.Canceled) {
				cr.Error = err.Error()
			}
			caseResult := CaseResult{Case: c, Result: res, Err: err, Latency: time.Duration(cr.LatencyMS) * time.Millisecond}
			for _, ev := range cfg.Evaluators {
				score, evalErr := ev.Evaluate(ctx, caseResult)
				if evalErr != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("case %s evaluator %s: %w", c.ID, ev.Name(), evalErr)
					}
					mu.Unlock()
				}
				cr.Scores[ev.Name()] = score
			}
			idx := j.caseIndex*cfg.Repeats + j.repeat
			mu.Lock()
			runs[idx] = cr
			mu.Unlock()
		}
	}
	workers := min(cfg.Concurrency, len(runs))
	wg.Add(workers)
	for range workers {
		go worker()
	}
sendJobs:
	for ci := range cfg.Dataset.Cases {
		for repeat := 0; repeat < cfg.Repeats; repeat++ {
			select {
			case <-ctx.Done():
				break sendJobs
			case jobs <- job{caseIndex: ci, repeat: repeat}:
			}
		}
	}
	close(jobs)
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return Experiment{}, err
	}
	if firstErr != nil {
		return Experiment{}, firstErr
	}
	exp := Experiment{ID: id.New("experiment"), StartedAt: runStarted, FinishedAt: time.Now().UTC(), Evaluators: names, Repeats: cfg.Repeats, Metadata: maps.Clone(cfg.Metadata), Cases: runs}
	exp.Summary = summarize(runs, names)
	return exp, nil
}

func summarize(runs []CaseRun, evaluators []string) ExperimentSummary {
	out := ExperimentSummary{ScoreMeans: map[string]float64{}, ScoreVariances: map[string]float64{}, CostKnown: true, Runs: len(runs)}
	for _, name := range evaluators {
		type acc struct {
			sum, sq float64
			n       int
		}
		byCase := map[string]acc{}
		var sum float64
		for _, r := range runs {
			v := clamp01(r.Scores[name].Value)
			sum += v
			a := byCase[r.Case.ID]
			a.sum += v
			a.sq += v * v
			a.n++
			byCase[r.Case.ID] = a
		}
		mean := sum / float64(len(runs))
		out.ScoreMeans[name] = mean
		var variance float64
		for _, a := range byCase {
			caseMean := a.sum / float64(a.n)
			variance += math.Max(0, a.sq/float64(a.n)-caseMean*caseMean)
		}
		out.ScoreVariances[name] = variance / float64(len(byCase))
		out.MeanScore += mean
	}
	out.MeanScore /= float64(len(evaluators))
	lat := make([]int64, 0, len(runs))
	for _, r := range runs {
		if r.Error != "" {
			out.Errors++
		}
		lat = append(lat, r.LatencyMS)
		if !r.Result.CostKnown {
			out.CostKnown = false
		}
		out.TotalCostUSD += r.Result.CostUSD
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	out.LatencyP50MS = percentile(lat, .50)
	out.LatencyP95MS = percentile(lat, .95)
	if !out.CostKnown {
		out.TotalCostUSD = 0
	}
	return out
}

func percentile(sorted []int64, p float64) int64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	return sorted[max(0, min(idx, len(sorted)-1))]
}

func clamp01(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

// SaveExperiment writes exp as indented JSON.
func SaveExperiment(path string, exp Experiment) error {
	data, err := json.MarshalIndent(exp, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o600)
}

// LoadExperiment reads a saved experiment.
func LoadExperiment(path string) (Experiment, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Experiment{}, err
	}
	var exp Experiment
	if err := json.Unmarshal(data, &exp); err != nil {
		return Experiment{}, err
	}
	return exp, nil
}

// Comparison is a per-case score comparison between two experiments.
type Comparison struct {
	MeanDelta map[string]float64 `json:"mean_delta"`
	Improved  []CaseDelta        `json:"improved,omitempty"`
	Regressed []CaseDelta        `json:"regressed,omitempty"`
	Unchanged int                `json:"unchanged"`
	Missing   []string           `json:"missing,omitempty"`
	Added     []string           `json:"added,omitempty"`
}

// CaseDelta is one case/evaluator score movement.
type CaseDelta struct {
	CaseID    string  `json:"case_id"`
	Evaluator string  `json:"evaluator"`
	Baseline  float64 `json:"baseline"`
	Current   float64 `json:"current"`
	Delta     float64 `json:"delta"`
}

// Compare compares current with baseline, averaging repeats per case.
func Compare(baseline, current Experiment) Comparison {
	out := Comparison{MeanDelta: map[string]float64{}, Regressed: []CaseDelta{}, Improved: []CaseDelta{}, Missing: []string{}, Added: []string{}}
	for _, name := range current.Evaluators {
		if base, ok := baseline.Summary.ScoreMeans[name]; ok {
			out.MeanDelta[name] = current.Summary.ScoreMeans[name] - base
		}
	}
	baseScores := caseScoreMap(baseline)
	curScores := caseScoreMap(current)
	for key, cur := range curScores {
		base, ok := baseScores[key]
		if !ok {
			if !slices.Contains(out.Added, key.caseID) {
				out.Added = append(out.Added, key.caseID)
			}
			continue
		}
		delta := cur.score - base.score
		d := CaseDelta{CaseID: key.caseID, Evaluator: key.evaluator, Baseline: base.score, Current: cur.score, Delta: delta}
		switch {
		case delta > 1e-9:
			out.Improved = append(out.Improved, d)
		case delta < -1e-9:
			out.Regressed = append(out.Regressed, d)
		default:
			out.Unchanged++
		}
	}
	sort.Slice(out.Improved, func(i, j int) bool {
		return out.Improved[i].CaseID+out.Improved[i].Evaluator < out.Improved[j].CaseID+out.Improved[j].Evaluator
	})
	sort.Slice(out.Regressed, func(i, j int) bool {
		return out.Regressed[i].CaseID+out.Regressed[i].Evaluator < out.Regressed[j].CaseID+out.Regressed[j].Evaluator
	})
	for key := range baseScores {
		if _, ok := curScores[key]; !ok && !slices.Contains(out.Missing, key.caseID) {
			out.Missing = append(out.Missing, key.caseID)
		}
	}
	sort.Strings(out.Missing)
	sort.Strings(out.Added)
	return out
}

type scoreKey struct{ caseID, evaluator string }
type scoreValue struct{ score float64 }

func caseScoreMap(exp Experiment) map[scoreKey]scoreValue {
	type acc struct {
		sum float64
		n   int
	}
	accs := map[scoreKey]acc{}
	for _, r := range exp.Cases {
		for name, score := range r.Scores {
			key := scoreKey{r.Case.ID, name}
			a := accs[key]
			a.sum += clamp01(score.Value)
			a.n++
			accs[key] = a
		}
	}
	out := map[scoreKey]scoreValue{}
	for key, a := range accs {
		out[key] = scoreValue{score: a.sum / float64(a.n)}
	}
	return out
}
