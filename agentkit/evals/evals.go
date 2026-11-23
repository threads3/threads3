// Package evals provides a lightweight, zero-dependency evaluation runner
// for agentkit and deep agents: datasets, deterministic graders, LLM-as-a-Judge,
// concurrent execution, Pass@k sampling, and latency/token/cost reporting.
package evals

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/trajectory"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// Case is one evaluation scenario.
type Case struct {
	ID                 string
	Prompt             string
	Input              agentkit.Input // optional; defaults to agentkit.Prompt(Prompt)
	Expected           string
	ExpectedTrajectory []trajectory.Call
	TrajectoryMode     trajectory.Mode // default trajectory.Subset
	Context            any             // passed via agentkit.WithContext
	Metadata           map[string]any
}

// Score is one grader's verdict on a single run attempt.
type Score struct {
	Name   string  `json:"name"`
	Pass   bool    `json:"pass"`
	Value  float64 `json:"value"` // 0.0 .. 1.0
	Reason string  `json:"reason,omitempty"`
}

// Grader scores an agent result for a Case.
type Grader interface {
	Name() string
	Grade(ctx context.Context, c Case, res *agentkit.Result) Score
}

// GraderFunc adapts a function to Grader.
type GraderFunc struct {
	ID string
	Fn func(ctx context.Context, c Case, res *agentkit.Result) Score
}

func (g GraderFunc) Name() string { return g.ID }
func (g GraderFunc) Grade(ctx context.Context, c Case, res *agentkit.Result) Score {
	s := g.Fn(ctx, c, res)
	if s.Name == "" {
		s.Name = g.ID
	}
	return s
}

// Contains passes when the agent's final text contains substr (or c.Expected
// when substr is empty).
func Contains(substr string) Grader {
	return GraderFunc{ID: "contains", Fn: func(_ context.Context, c Case, res *agentkit.Result) Score {
		want := substr
		if want == "" {
			want = c.Expected
		}
		ok := res != nil && strings.Contains(res.Text(), want)
		if ok {
			return Score{Pass: true, Value: 1}
		}
		return Score{Pass: false, Value: 0, Reason: fmt.Sprintf("missing %q", want)}
	}}
}

// NotContains passes when the final text does not contain substr.
func NotContains(substr string) Grader {
	return GraderFunc{ID: "not_contains", Fn: func(_ context.Context, _ Case, res *agentkit.Result) Score {
		if res != nil && strings.Contains(res.Text(), substr) {
			return Score{Pass: false, Value: 0, Reason: fmt.Sprintf("unexpectedly contained %q", substr)}
		}
		return Score{Pass: true, Value: 1}
	}}
}

// ExactMatch passes when trimmed final text equals expected (or c.Expected).
func ExactMatch(expected string) Grader {
	return GraderFunc{ID: "exact_match", Fn: func(_ context.Context, c Case, res *agentkit.Result) Score {
		want := expected
		if want == "" {
			want = c.Expected
		}
		got := ""
		if res != nil {
			got = strings.TrimSpace(res.Text())
		}
		if got == strings.TrimSpace(want) {
			return Score{Pass: true, Value: 1}
		}
		return Score{Pass: false, Value: 0, Reason: fmt.Sprintf("got %q, want %q", got, want)}
	}}
}

// Regex passes when the final text matches pattern.
func Regex(pattern string) Grader {
	re := regexp.MustCompile(pattern)
	return GraderFunc{ID: "regex", Fn: func(_ context.Context, _ Case, res *agentkit.Result) Score {
		if res != nil && re.MatchString(res.Text()) {
			return Score{Pass: true, Value: 1}
		}
		return Score{Pass: false, Value: 0, Reason: fmt.Sprintf("did not match /%s/", pattern)}
	}}
}

// JSONValid passes when the final text is valid JSON (raw or fenced ```json).
func JSONValid() Grader {
	return GraderFunc{ID: "json_valid", Fn: func(_ context.Context, _ Case, res *agentkit.Result) Score {
		if res == nil {
			return Score{Pass: false, Reason: "nil result"}
		}
		txt := strings.TrimSpace(res.Text())
		if json.Valid([]byte(txt)) {
			return Score{Pass: true, Value: 1}
		}
		if _, rest, ok := strings.Cut(txt, "```json"); ok {
			if body, _, ok2 := strings.Cut(rest, "```"); ok2 && json.Valid([]byte(strings.TrimSpace(body))) {
				return Score{Pass: true, Value: 1}
			}
		}
		return Score{Pass: false, Reason: "output is not valid JSON"}
	}}
}

// Trajectory checks the tool-call trajectory against Case.ExpectedTrajectory.
func Trajectory(defaultMode trajectory.Mode) Grader {
	return GraderFunc{ID: "trajectory", Fn: func(_ context.Context, c Case, res *agentkit.Result) Score {
		if len(c.ExpectedTrajectory) == 0 {
			return Score{Pass: true, Value: 1}
		}
		if res == nil {
			return Score{Pass: false, Reason: "nil result"}
		}
		mode := c.TrajectoryMode
		if mode == "" {
			mode = defaultMode
		}
		if mode == "" {
			mode = trajectory.Subset
		}
		if err := trajectory.Match(trajectory.Of(res.Messages), c.ExpectedTrajectory, mode); err != nil {
			return Score{Pass: false, Reason: err.Error()}
		}
		return Score{Pass: true, Value: 1}
	}}
}

// LLMJudge grades the agent's final answer using judgeModel against criteria.
// Unparseable judge replies fail closed (Pass=false) so broken judges never
// register false positives.
func LLMJudge(judgeModel model.Model, criteria string) Grader {
	return GraderFunc{ID: "llm_judge", Fn: func(ctx context.Context, c Case, res *agentkit.Result) Score {
		if judgeModel == nil {
			return Score{Pass: false, Reason: "judge model is nil"}
		}
		ans := ""
		if res != nil {
			ans = res.Text()
		}
		prompt := fmt.Sprintf("Evaluate the assistant's answer against the criteria.\n\nUser prompt:\n%s\n\nExpected reference (if any):\n%s\n\nAssistant answer:\n%s\n\nCriteria:\n%s\n\nRespond ONLY with compact JSON: {\"pass\": true|false, \"score\": 0.0-1.0, \"reason\": \"short explanation\"}",
			c.Prompt, c.Expected, ans, criteria)
		st, err := judgeModel.Stream(ctx, &model.Request{
			System:   "You are a strict, objective evaluator. Output only valid JSON.",
			Messages: []schema.Message{agentkit.UserText(prompt)},
		})
		if err != nil {
			return Score{Pass: false, Reason: "judge call failed: " + err.Error()}
		}
		msg, err := model.Collect(st, nil)
		if err != nil {
			return Score{Pass: false, Reason: "judge stream failed: " + err.Error()}
		}
		raw := strings.TrimSpace(agentkit.TextOf(*msg))
		if _, rest, ok := strings.Cut(raw, "```json"); ok {
			if body, _, ok2 := strings.Cut(rest, "```"); ok2 {
				raw = strings.TrimSpace(body)
			}
		}
		var v struct {
			Pass   *bool    `json:"pass"`
			Score  *float64 `json:"score"`
			Reason string   `json:"reason"`
		}
		if err := json.Unmarshal([]byte(raw), &v); err != nil || v.Pass == nil {
			return Score{Pass: false, Reason: "unparseable judge verdict: " + raw}
		}
		val := 0.0
		if v.Score != nil {
			val = *v.Score
		} else if *v.Pass {
			val = 1.0
		}
		return Score{Pass: *v.Pass, Value: val, Reason: v.Reason}
	}}
}

// AgentRunner is satisfied by *agentkit.Agent and *deep.Agent.
type AgentRunner interface {
	Invoke(ctx context.Context, thread string, in agentkit.Input, opts ...agentkit.InvokeOption) (*agentkit.Result, error)
}

// Runner executes a dataset of Cases against an Agent.
type Runner struct {
	Agent       AgentRunner
	Graders     []Grader
	PassK       int // attempts per case (default 1)
	Concurrency int // max concurrent attempts (default 4)
	Pricing     model.PriceTable
	ModelInfo   model.Info // optional default model info for cost estimation
}

// AttemptResult records one execution attempt of a Case.
type AttemptResult struct {
	Attempt  int           `json:"attempt"`
	Pass     bool          `json:"pass"`
	Scores   []Score       `json:"scores"`
	Duration time.Duration `json:"duration"`
	Usage    schema.Usage  `json:"usage"`
	CostUSD  float64       `json:"cost_usd,omitempty"`
	Error    string        `json:"error,omitempty"`
	Output   string        `json:"output,omitempty"`
}

// CaseReport summarizes all attempts of a single Case.
type CaseReport struct {
	ID       string          `json:"id"`
	PassAny  bool            `json:"pass_any"` // true if >=1 of PassK attempts passed
	PassRate float64         `json:"pass_rate"`
	Attempts []AttemptResult `json:"attempts"`
}

// Report is the aggregated evaluation outcome across all cases.
type Report struct {
	Cases        []CaseReport  `json:"cases"`
	TotalCases   int           `json:"total_cases"`
	PassedCases  int           `json:"passed_cases"` // Pass@k passed
	PassAtK      float64       `json:"pass_at_k"`
	AvgLatency   time.Duration `json:"avg_latency"`
	P95Latency   time.Duration `json:"p95_latency"`
	TotalUsage   schema.Usage  `json:"total_usage"`
	TotalCostUSD float64       `json:"total_cost_usd,omitempty"`
}

// Run executes cases concurrently (PassK attempts per case) and returns the
// aggregated Report.
func (r Runner) Run(ctx context.Context, cases []Case) Report {
	k := max(r.PassK, 1)
	conc := r.Concurrency
	if conc <= 0 {
		conc = 4
	}
	prices := r.Pricing
	if prices == nil {
		prices = model.DefaultPricing()
	}

	out := Report{
		Cases:      make([]CaseReport, len(cases)),
		TotalCases: len(cases),
		TotalUsage: schema.Usage{Known: true},
	}
	for i, c := range cases {
		id := c.ID
		if id == "" {
			id = fmt.Sprintf("case-%d", i+1)
		}
		out.Cases[i] = CaseReport{ID: id, Attempts: make([]AttemptResult, k)}
	}

	type job struct{ ci, ai int }
	jobs := make(chan job, len(cases)*k)
	for ci := range cases {
		for ai := range k {
			jobs <- job{ci, ai}
		}
	}
	close(jobs)

	var wg sync.WaitGroup
	for range min(conc, max(len(cases)*k, 1)) {
		wg.Go(func() {
			for j := range jobs {
				out.Cases[j.ci].Attempts[j.ai] = r.runOne(ctx, cases[j.ci], j.ai+1, prices)
			}
		})
	}
	wg.Wait()

	var durs []time.Duration
	var totalDur time.Duration
	for i := range out.Cases {
		cr := &out.Cases[i]
		passed := 0
		for _, a := range cr.Attempts {
			durs = append(durs, a.Duration)
			totalDur += a.Duration
			if a.Usage.Known {
				out.TotalUsage.Add(&a.Usage)
			} else {
				out.TotalUsage.Known = false
			}
			out.TotalCostUSD += a.CostUSD
			if a.Pass {
				passed++
			}
		}
		cr.PassRate = float64(passed) / float64(len(cr.Attempts))
		cr.PassAny = passed > 0
		if cr.PassAny {
			out.PassedCases++
		}
	}
	if out.TotalCases > 0 {
		out.PassAtK = float64(out.PassedCases) / float64(out.TotalCases)
	}
	if len(durs) > 0 {
		out.AvgLatency = totalDur / time.Duration(len(durs))
		slices.Sort(durs)
		p95Idx := int(float64(len(durs)-1) * 0.95)
		out.P95Latency = durs[p95Idx]
	}
	return out
}

func (r Runner) runOne(ctx context.Context, c Case, attempt int, prices model.PriceTable) AttemptResult {
	start := time.Now()
	in := c.Input
	if in == nil {
		in = agentkit.Prompt(c.Prompt)
	}
	var opts []agentkit.InvokeOption
	if c.Context != nil {
		opts = append(opts, agentkit.WithContext(c.Context))
	}
	res, err := r.Agent.Invoke(ctx, "", in, opts...)
	dur := time.Since(start)
	ar := AttemptResult{Attempt: attempt, Duration: dur}
	if err != nil {
		ar.Error = err.Error()
		return ar
	}
	ar.Output = res.Text()
	ar.Usage = res.Usage()
	if ar.Usage.Known {
		info := r.ModelInfo
		for i := len(res.Messages) - 1; i >= 0; i-- {
			if res.Messages[i].Role == schema.RoleAssistant && res.Messages[i].Model != "" {
				info.Model = res.Messages[i].Model
				break
			}
		}
		if p, ok := prices.Lookup(info); ok {
			ar.CostUSD, _ = p.Cost(ar.Usage)
		}
	}
	allPass := true
	for _, g := range r.Graders {
		sc := g.Grade(ctx, c, res)
		ar.Scores = append(ar.Scores, sc)
		if !sc.Pass {
			allPass = false
		}
	}
	ar.Pass = allPass
	return ar
}

// FormatTable renders a concise terminal summary table of the evaluation report.
func (rep Report) FormatTable() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%-24s %-8s %-10s %s\n", "CASE", "PASS@K", "RATE", "AVG_LAT")
	for _, c := range rep.Cases {
		status := "FAIL"
		if c.PassAny {
			status = "PASS"
		}
		var sum time.Duration
		for _, a := range c.Attempts {
			sum += a.Duration
		}
		avg := time.Duration(0)
		if len(c.Attempts) > 0 {
			avg = sum / time.Duration(len(c.Attempts))
		}
		fmt.Fprintf(&b, "%-24s %-8s %5.1f%%     %s\n", c.ID, status, c.PassRate*100, avg.Round(time.Millisecond))
	}
	fmt.Fprintf(&b, "TOTAL: %d/%d (%.1f%%) avg=%s p95=%s cost=$%.4f\n",
		rep.PassedCases, rep.TotalCases, rep.PassAtK*100,
		rep.AvgLatency.Round(time.Millisecond), rep.P95Latency.Round(time.Millisecond), rep.TotalCostUSD)
	return b.String()
}
