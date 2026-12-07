package evals

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	jsonschema6 "github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// Score is one evaluator result, normalized to 0–1.
type Score struct {
	Value  float64 `json:"value"`
	Reason string  `json:"reason,omitempty"`
}

// Evaluator scores one completed case.
type Evaluator interface {
	Name() string
	Evaluate(ctx context.Context, r CaseResult) (Score, error)
}

// CaseResult is the target outcome evaluator implementations inspect.
type CaseResult struct {
	Case    Case
	Result  Result
	Err     error
	Latency time.Duration
}

type evaluatorFunc struct {
	name string
	fn   func(context.Context, CaseResult) (Score, error)
}

func (e evaluatorFunc) Name() string { return e.name }
func (e evaluatorFunc) Evaluate(ctx context.Context, r CaseResult) (Score, error) {
	return e.fn(ctx, r)
}

func targetFailed(r CaseResult) bool { return r.Err != nil }

func failedScore(err error) Score {
	return Score{Value: 0, Reason: "target error: " + err.Error()}
}

// ExactMatch scores 1 when the answer text equals the expected text after
// trimming surrounding whitespace.
func ExactMatch() Evaluator {
	return evaluatorFunc{"exact_match", func(_ context.Context, r CaseResult) (Score, error) {
		if targetFailed(r) {
			return failedScore(r.Err), nil
		}
		if strings.TrimSpace(r.Result.Text) == strings.TrimSpace(r.Case.Expected.Text) {
			return Score{Value: 1, Reason: "exact match"}, nil
		}
		return Score{Value: 0, Reason: "answer differs from expected text"}, nil
	}}
}

var evalSchemaCache sync.Map // map[string]*jsonschema6.Schema

func compileEvalSchema(raw json.RawMessage) (*jsonschema6.Schema, error) {
	if v, ok := evalSchemaCache.Load(string(raw)); ok {
		return v.(*jsonschema6.Schema), nil
	}
	doc, err := jsonschema6.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	c := jsonschema6.NewCompiler()
	if err := c.AddResource("expected.schema.json", doc); err != nil {
		return nil, err
	}
	s, err := c.Compile("expected.schema.json")
	if err != nil {
		return nil, err
	}
	actual, _ := evalSchemaCache.LoadOrStore(string(raw), s)
	return actual.(*jsonschema6.Schema), nil
}

// JSONSchema validates the answer (or structured Output when present) as
// JSON against schema. It scores 1 for valid and 0 otherwise.
func JSONSchema(schemaRaw json.RawMessage) Evaluator {
	return evaluatorFunc{"json_schema", func(_ context.Context, r CaseResult) (Score, error) {
		if targetFailed(r) {
			return failedScore(r.Err), nil
		}
		raw := r.Result.Output
		if len(raw) == 0 {
			raw = json.RawMessage(strings.TrimSpace(r.Result.Text))
		}
		if len(raw) == 0 || !json.Valid(raw) {
			return Score{Value: 0, Reason: "answer is not valid JSON"}, nil
		}
		compiled, err := compileEvalSchema(schemaRaw)
		if err != nil {
			return Score{}, fmt.Errorf("compile expected schema: %w", err)
		}
		var v any
		if err := json.Unmarshal(raw, &v); err != nil {
			return Score{}, err
		}
		if err := compiled.Validate(v); err != nil {
			return Score{Value: 0, Reason: err.Error()}, nil
		}
		return Score{Value: 1, Reason: "valid JSON"}, nil
	}}
}

// ExpectedJSONSchema validates each answer against the schema stored in the
// case's Expected.JSONSchema. Cases without a schema score 0.
func ExpectedJSONSchema() Evaluator {
	return evaluatorFunc{"json_schema", func(ctx context.Context, r CaseResult) (Score, error) {
		if len(r.Case.Expected.JSONSchema) == 0 {
			if targetFailed(r) {
				return failedScore(r.Err), nil
			}
			return Score{Value: 0, Reason: "case has no expected json_schema"}, nil
		}
		return JSONSchema(r.Case.Expected.JSONSchema).Evaluate(ctx, r)
	}}
}

// TrajectoryMode controls how expected tool names are compared.
type TrajectoryMode int

const (
	// TrajectoryExact requires the exact ordered trajectory.
	TrajectoryExact TrajectoryMode = iota
	// Subset requires the expected names to appear as an ordered subsequence.
	Subset
)

// Trajectory compares expected tool names with the actual ordered tool
// trajectory. Dataset cases fill Expected.Tools.
func Trajectory(mode TrajectoryMode) Evaluator {
	name := "trajectory"
	if mode == Subset {
		name = "trajectory_subset"
	}
	return evaluatorFunc{name, func(_ context.Context, r CaseResult) (Score, error) {
		if targetFailed(r) {
			return failedScore(r.Err), nil
		}
		got := toolNames(r.Result.ToolCalls)
		want := append([]string(nil), r.Case.Expected.Tools...)
		ok := false
		switch mode {
		case TrajectoryExact:
			ok = equalStrings(got, want)
		case Subset:
			ok = orderedSubset(got, want)
		default:
			return Score{}, fmt.Errorf("unknown trajectory mode %d", mode)
		}
		if ok {
			return Score{Value: 1, Reason: "trajectory matched"}, nil
		}
		return Score{Value: 0, Reason: fmt.Sprintf("tools got %v want %v", got, want)}, nil
	}}
}

// ToolAccuracy scores the F1 overlap of actual and expected tool names,
// ignoring order and duplicates. Both empty scores 1.
func ToolAccuracy() Evaluator {
	return evaluatorFunc{"tool_accuracy", func(_ context.Context, r CaseResult) (Score, error) {
		if targetFailed(r) {
			return failedScore(r.Err), nil
		}
		got := map[string]bool{}
		for _, c := range r.Result.ToolCalls {
			got[c.Name] = true
		}
		want := map[string]bool{}
		for _, name := range r.Case.Expected.Tools {
			want[name] = true
		}
		if len(got) == 0 && len(want) == 0 {
			return Score{Value: 1, Reason: "no tools expected or used"}, nil
		}
		var hit int
		for name := range want {
			if got[name] {
				hit++
			}
		}
		precision, recall := 0.0, 0.0
		if len(got) != 0 {
			precision = float64(hit) / float64(len(got))
		}
		if len(want) != 0 {
			recall = float64(hit) / float64(len(want))
		}
		if precision+recall == 0 {
			return Score{Value: 0, Reason: "no expected tool overlap"}, nil
		}
		f1 := 2 * precision * recall / (precision + recall)
		return Score{Value: f1, Reason: fmt.Sprintf("precision %.2f recall %.2f", precision, recall)}, nil
	}}
}

// Cost scores 1 when the target's known cost is at most maxUSD. Unknown or
// over-budget cost scores 0.
func Cost(maxUSD float64) Evaluator {
	return evaluatorFunc{"cost", func(_ context.Context, r CaseResult) (Score, error) {
		if targetFailed(r) {
			return failedScore(r.Err), nil
		}
		if !r.Result.CostKnown {
			return Score{Value: 0, Reason: "cost unknown"}, nil
		}
		if r.Result.CostUSD <= maxUSD {
			return Score{Value: 1, Reason: fmt.Sprintf("cost $%.6f within $%.6f", r.Result.CostUSD, maxUSD)}, nil
		}
		return Score{Value: 0, Reason: fmt.Sprintf("cost $%.6f exceeds $%.6f", r.Result.CostUSD, maxUSD)}, nil
	}}
}

// Latency scores 1 when the case latency is at most max. It is a per-case
// threshold; Experiment also reports aggregate p50/p95 latency.
func Latency(max time.Duration) Evaluator {
	return evaluatorFunc{"latency", func(_ context.Context, r CaseResult) (Score, error) {
		if targetFailed(r) {
			return failedScore(r.Err), nil
		}
		if r.Latency <= max {
			return Score{Value: 1, Reason: "latency within budget"}, nil
		}
		return Score{Value: 0, Reason: fmt.Sprintf("latency %s exceeds %s", r.Latency, max)}, nil
	}}
}

// LLMJudge asks judge to grade the answer against criteria. The judge must
// return JSON {"score":0..1,"reason":"..."}; malformed or failing judges
// score 0 rather than passing.
func LLMJudge(judge model.Model, criteria string) Evaluator {
	return evaluatorFunc{"llm_judge", func(ctx context.Context, r CaseResult) (Score, error) {
		if judge == nil {
			return Score{}, fmt.Errorf("nil judge model")
		}
		if targetFailed(r) {
			return failedScore(r.Err), nil
		}
		answer := r.Result.Text
		if strings.TrimSpace(answer) == "" && len(r.Result.Output) != 0 {
			answer = string(r.Result.Output)
		}
		prompt := "Grade the answer against the criteria. Return only JSON {\"score\":number,\"reason\":string}; score must be between 0 and 1.\n\nCriteria:\n" + criteria + "\n\nInput:\n" + r.Case.Input + "\n\nExpected answer, when present:\n" + r.Case.Expected.Text + "\n\nAnswer:\n" + answer
		stream, err := judge.Stream(ctx, &model.Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: prompt}}}}})
		if err != nil {
			return Score{Value: 0, Reason: "judge error: " + err.Error()}, nil
		}
		msg, err := model.Collect(stream, nil)
		if err != nil {
			return Score{Value: 0, Reason: "judge error: " + err.Error()}, nil
		}
		var out struct {
			Score  float64 `json:"score"`
			Reason string  `json:"reason"`
		}
		text := schema.Text(msg.Content)
		if err := json.Unmarshal([]byte(jsonObject(text)), &out); err != nil || out.Score < 0 || out.Score > 1 {
			return Score{Value: 0, Reason: "judge returned malformed score"}, nil
		}
		return Score{Value: out.Score, Reason: out.Reason}, nil
	}}
}

func jsonObject(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.Index(s, "{"); i >= 0 {
		if j := strings.LastIndex(s, "}"); j > i {
			return s[i : j+1]
		}
	}
	return s
}

func toolNames(calls []ToolCall) []string {
	out := make([]string, len(calls))
	for i, c := range calls {
		out[i] = c.Name
	}
	return out
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func orderedSubset(got, want []string) bool {
	pos := 0
	for _, name := range got {
		if pos < len(want) && name == want[pos] {
			pos++
		}
	}
	return pos == len(want)
}
