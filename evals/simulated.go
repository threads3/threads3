package evals

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// UserSimulator uses a model to play the user in a multi-turn evaluation.
type UserSimulator struct {
	Model    model.Model
	Persona  string
	Goal     string
	MaxTurns int
}

// SimulatedUser builds a simulated user. maxTurns includes the initial
// dataset input; zero means three turns.
func SimulatedUser(m model.Model, persona, goal string, maxTurns int) UserSimulator {
	if maxTurns <= 0 {
		maxTurns = 3
	}
	return UserSimulator{Model: m, Persona: persona, Goal: goal, MaxTurns: maxTurns}
}

// Wrap returns a target that drives base through a multi-turn simulated
// conversation. The final Result is the aggregate of all agent turns.
func (u UserSimulator) Wrap(base Target) Target {
	return simulatedTarget{user: u, base: base}
}

type simulatedTarget struct {
	user UserSimulator
	base Target
}

func (t simulatedTarget) NewSession(ctx context.Context) (Session, error) {
	if t.user.Model == nil {
		return nil, errors.New("evals: simulated user needs a model")
	}
	if t.base == nil {
		return nil, errors.New("evals: simulated user needs a base target")
	}
	sess, err := t.base.NewSession(ctx)
	if err != nil {
		return nil, err
	}
	return &simulatedSession{user: t.user, base: sess}, nil
}

type simulatedSession struct {
	user UserSimulator
	base Session
}

func (s *simulatedSession) Send(ctx context.Context, input string) (Result, error) {
	var total Result
	var transcript strings.Builder
	next := input
	for turn := 1; ; turn++ {
		res, err := s.base.Send(ctx, next)
		mergeResult(&total, res)
		total.Turns = turn
		fmt.Fprintf(&transcript, "user: %s\nassistant: %s\n", next, res.Text)
		if err != nil {
			return total, err
		}
		if turn >= s.user.MaxTurns {
			return total, nil
		}
		decision, err := s.decide(ctx, transcript.String())
		if err != nil {
			return total, err
		}
		if decision.Done {
			return total, nil
		}
		next = strings.TrimSpace(decision.Message)
		if next == "" {
			return total, errors.New("evals: simulated user returned an empty reply")
		}
	}
}

type userDecision struct {
	Done    bool   `json:"done"`
	Message string `json:"message"`
	Reason  string `json:"reason,omitempty"`
}

func (s *simulatedSession) decide(ctx context.Context, transcript string) (userDecision, error) {
	prompt := "You are simulating a user evaluating an assistant. Return only JSON {\"done\":boolean,\"message\":string,\"reason\":string}. Use done=true when the goal is achieved; otherwise message is the user's next reply.\n\nPersona:\n" + s.user.Persona + "\n\nGoal:\n" + s.user.Goal + "\n\nConversation so far:\n" + transcript
	stream, err := s.user.Model.Stream(ctx, &model.Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: prompt}}}}})
	if err != nil {
		return userDecision{}, err
	}
	msg, err := model.Collect(stream, nil)
	if err != nil {
		return userDecision{}, err
	}
	var out userDecision
	if err := json.Unmarshal([]byte(jsonObject(schema.Text(msg.Content))), &out); err != nil {
		return userDecision{}, errors.New("evals: simulated user returned malformed JSON")
	}
	return out, nil
}

func mergeResult(total *Result, res Result) {
	if total.Text != "" || res.Text != "" {
		total.Text = res.Text
	}
	total.Output = append(json.RawMessage(nil), res.Output...)
	total.ToolCalls = append(total.ToolCalls, res.ToolCalls...)
	if res.Usage != nil {
		if total.Usage == nil {
			u := *res.Usage
			total.Usage = &u
		} else {
			total.Usage.Add(res.Usage)
		}
	}
	if total.Turns == 0 {
		total.CostKnown = res.CostKnown
	} else {
		total.CostKnown = total.CostKnown && res.CostKnown
	}
	total.CostUSD += res.CostUSD
}
