package team

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"strings"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

// Guardrail validates one typed task output. A non-nil error retries the task
// with that validation error in the prompt until MaxRetries is exhausted.
type Guardrail[T any] func(ctx context.Context, out T) error

// AnyTask is the type-erased dependency form used in Task.Context.
type AnyTask interface {
	key() string
	runAny(c durable.Ctx, input string) (any, error)
}

// Task is one durable typed unit of agent work. Agent must already be
// configured with structured output compatible with T (see OutputSchema[T]);
// Run decodes the recorded answer with agent.Output[T].
type Task[T any] struct {
	Description    string
	ExpectedOutput string
	Agent          *agent.Agent
	Guardrails     []Guardrail[T]
	MaxRetries     int
	Context        []AnyTask
}

func (t Task[T]) key() string {
	h := sha256.Sum256([]byte(reflect.TypeFor[T]().String() + "\x00" + t.Description + "\x00" + t.ExpectedOutput))
	return "task-" + hex.EncodeToString(h[:8])
}

func (t Task[T]) runAny(c durable.Ctx, input string) (any, error) {
	return Run(c, t, input)
}

type attemptOutcome struct {
	Output json.RawMessage `json:"output,omitempty"`
	Err    string          `json:"error,omitempty"`
}

// Run executes t durably. Dependencies in Context run first; their outputs
// are injected into the prompt. Failed guardrails retry with the validation
// error, by default two retries after the first attempt.
func Run[T any](c durable.Ctx, t Task[T], input string) (T, error) {
	var zero T
	if t.Agent == nil {
		return zero, errors.New("team: task has nil agent")
	}
	maxRetries := t.MaxRetries
	if maxRetries == 0 {
		maxRetries = 2
	}
	ctxOutputs := make([]string, 0, len(t.Context))
	for i, dep := range t.Context {
		if dep == nil {
			return zero, fmt.Errorf("team: nil context task %d", i)
		}
		out, err := dep.runAny(c, input)
		if err != nil {
			return zero, fmt.Errorf("team: context task %s: %w", dep.key(), err)
		}
		raw, err := json.Marshal(out)
		if err != nil {
			return zero, err
		}
		ctxOutputs = append(ctxOutputs, string(raw))
	}
	prompt := buildTaskPrompt(t, input, ctxOutputs, "")
	var lastErr error
	for attempt := 0; attempt <= maxRetries; attempt++ {
		key := fmt.Sprintf("%s.attempt.%d", t.key(), attempt)
		res, err := invokeAgent(c, key, "task", t.Agent, prompt)
		if err != nil {
			return zero, err
		}
		outcome, err := durable.Step(c, key+".validate", func(ctx context.Context) (attemptOutcome, error) {
			if len(res.Output) == 0 {
				return attemptOutcome{Err: "no output"}, nil
			}
			var out T
			if err := json.Unmarshal(json.RawMessage(res.Output), &out); err != nil {
				return attemptOutcome{Err: "decode output: " + err.Error()}, nil
			}
			for i, g := range t.Guardrails {
				if g == nil {
					continue
				}
				if err := g(ctx, out); err != nil {
					return attemptOutcome{Err: fmt.Sprintf("guardrail %d: %v", i, err)}, nil
				}
			}
			return attemptOutcome{Output: json.RawMessage(res.Output)}, nil
		})
		if err != nil {
			return zero, err
		}
		if outcome.Err == "" {
			var out T
			if err := json.Unmarshal(outcome.Output, &out); err != nil {
				return zero, err
			}
			return out, nil
		}
		lastErr = errors.New(outcome.Err)
		prompt = buildTaskPrompt(t, input, ctxOutputs, outcome.Err)
	}
	return zero, fmt.Errorf("team: task failed after %d retries: %w", maxRetries, lastErr)
}

func buildTaskPrompt[T any](t Task[T], input string, contexts []string, validationErr string) string {
	var b strings.Builder
	b.WriteString("Task:\n")
	b.WriteString(t.Description)
	if t.ExpectedOutput != "" {
		b.WriteString("\n\nExpected output:\n")
		b.WriteString(t.ExpectedOutput)
	}
	if len(contexts) != 0 {
		b.WriteString("\n\nContext from upstream tasks:\n")
		for _, s := range contexts {
			b.WriteString("- ")
			b.WriteString(s)
			b.WriteByte('\n')
		}
	}
	if validationErr != "" {
		b.WriteString("\n\nYour previous output failed validation: ")
		b.WriteString(validationErr)
		b.WriteString("\nCorrect it and return the complete structured output again.")
	}
	b.WriteString("\n\nInput:\n")
	b.WriteString(input)
	return b.String()
}

// OutputSchema derives the structured-output schema for a struct type T using
// the same reflection rules as tool.Typed. Use it in agent.Config.Output.
func OutputSchema[T any]() json.RawMessage {
	return tool.SchemaOf(reflect.New(reflect.TypeFor[T]()).Elem().Interface())
}

// JSONSchema requires the marshaled output to satisfy schema.
func JSONSchema[T any](schemaBytes json.RawMessage) Guardrail[T] {
	return func(_ context.Context, out T) error {
		raw, err := json.Marshal(out)
		if err != nil {
			return err
		}
		return tool.Validate(tool.Spec{Name: "task_output", InputSchema: schemaBytes}, raw)
	}
}

// Regexp requires the output (a string, or its JSON encoding) to match re.
func Regexp[T any](re *regexp.Regexp) Guardrail[T] {
	return func(_ context.Context, out T) error {
		if re == nil {
			return errors.New("nil regexp")
		}
		var text string
		if s, ok := any(out).(string); ok {
			text = s
		} else {
			raw, _ := json.Marshal(out)
			text = string(raw)
		}
		if !re.MatchString(text) {
			return fmt.Errorf("output does not match %s", re)
		}
		return nil
	}
}

// MaxLength bounds the output's string or JSON-encoded length in runes.
func MaxLength[T any](max int) Guardrail[T] {
	return func(_ context.Context, out T) error {
		var text string
		if s, ok := any(out).(string); ok {
			text = s
		} else {
			raw, _ := json.Marshal(out)
			text = string(raw)
		}
		if len([]rune(text)) > max {
			return fmt.Errorf("output length exceeds %d runes", max)
		}
		return nil
	}
}

// LLMJudge asks judge to assess the output against criteria. The judge must
// answer PASS or FAIL followed by an optional reason.
func LLMJudge[T any](judge model.Model, criteria string) Guardrail[T] {
	return func(ctx context.Context, out T) error {
		if judge == nil {
			return errors.New("nil judge model")
		}
		raw, err := json.Marshal(out)
		if err != nil {
			return err
		}
		stream, err := judge.Stream(ctx, &model.Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "Criteria:\n" + criteria + "\n\nOutput:\n" + string(raw) + "\n\nAnswer PASS if it satisfies the criteria, otherwise FAIL and one concise reason."}}}}})
		if err != nil {
			return err
		}
		msg, err := model.Collect(stream, nil)
		if err != nil {
			return err
		}
		var text strings.Builder
		for _, b := range msg.Content {
			if b.Type == schema.BlockText {
				text.WriteString(b.Text)
			}
		}
		answer := strings.TrimSpace(text.String())
		if strings.HasPrefix(strings.ToUpper(answer), "PASS") {
			return nil
		}
		if answer == "" {
			return errors.New("judge returned no verdict")
		}
		return errors.New(answer)
	}
}

// Persona formats CrewAI-style role/goal/backstory as a prompt template. It
// deliberately stays outside the core agent and task types.
func Persona(role, goal, backstory string) string {
	var b strings.Builder
	if role != "" {
		b.WriteString("You are ")
		b.WriteString(role)
		b.WriteString(".\n")
	}
	if goal != "" {
		b.WriteString("Your goal is ")
		b.WriteString(goal)
		b.WriteString(".\n")
	}
	if backstory != "" {
		b.WriteString("Backstory:\n")
		b.WriteString(backstory)
	}
	return strings.TrimSpace(b.String())
}
