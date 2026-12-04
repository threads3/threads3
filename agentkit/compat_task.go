package agentkit

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/log"
)

// legacyTaskOutcome is the serializable result of one kernel-style task.
// Interrupt is a pause request; the other fields mirror kernel.Command.
type legacyTaskOutcome struct {
	Update    []kernel.Write   `json:"update,omitempty"`
	Goto      []string         `json:"goto,omitempty"`
	Send      []kernel.Send    `json:"send,omitempty"`
	ToParent  bool             `json:"to_parent,omitempty"`
	Interrupt *legacyTaskPause `json:"interrupt,omitempty"`
	Commits   []Commit         `json:"commits,omitempty"`
}

type legacyTaskPause struct {
	Index int             `json:"index"`
	Key   string          `json:"key,omitempty"`
	Value json.RawMessage `json:"value"`
}

// runLegacyTask executes fn with kernel task semantics on top of durable
// execution. Every attempt is memoized as a step. A pause is first memoized
// as that attempt's outcome and then exposed as a durable await; answering it
// starts the next attempt with the answer in kernel's ordered/keyed resume
// tables, so fn is rerun from the start exactly as a kernel node is.
func runLegacyTask(c durable.Ctx, name, pausePrefix string, env kernel.TaskEnv, fn kernel.Node, s kernel.State) (legacyTaskOutcome, error) {
	ex, err := runLegacyTaskExec(c, name, pausePrefix, env, fn, s)
	return ex.outcome, err
}

type legacyTaskExecution struct {
	outcome legacyTaskOutcome
	live    bool
}

func runLegacyTaskExec(c durable.Ctx, name, pausePrefix string, env kernel.TaskEnv, fn kernel.Node, s kernel.State) (legacyTaskExecution, error) {
	var ordered []json.RawMessage
	keyed := map[string]json.RawMessage{}
	for attempt := 1; ; attempt++ {
		executed := false
		attemptEnv := env
		attemptEnv.Info.Attempt = attempt
		attemptEnv.Resumes = append([]json.RawMessage(nil), ordered...)
		attemptEnv.Keyed = make(map[string]json.RawMessage, len(keyed))
		for k, v := range keyed {
			attemptEnv.Keyed[k] = append(json.RawMessage(nil), v...)
		}
		out, err := durable.StepEntries(c, name+"-attempt", func(ctx context.Context) (legacyTaskOutcome, []log.Entry, error) {
			executed = true
			var captured []Commit
			ctx = context.WithValue(ctx, commitCaptureKey{}, &captured)
			res, err := kernel.RunTask(ctx, attemptEnv, fn, s)
			if err != nil {
				return legacyTaskOutcome{}, nil, err
			}
			out := legacyTaskOutcome{Interrupt: (*legacyTaskPause)(res.Interrupt), Commits: captured}
			if res.Command != nil {
				out.Update = append([]kernel.Write(nil), res.Command.Update...)
				out.Goto = append([]string(nil), res.Command.Goto...)
				out.Send = append([]kernel.Send(nil), res.Command.Send...)
				out.ToParent = res.Command.ToParent
			}
			entries, _, _, err := messageEntries(out.Update)
			if err != nil {
				return legacyTaskOutcome{}, nil, err
			}
			return out, entries, nil
		})
		if err != nil {
			return legacyTaskExecution{}, err
		}
		if out.Interrupt == nil {
			return legacyTaskExecution{outcome: out, live: executed}, nil
		}
		p := out.Interrupt
		part := p.Key
		if part == "" {
			part = fmt.Sprint(p.Index)
		}
		answer, err := durable.Await[json.RawMessage](c, pausePrefix+part, p.Value)
		if err != nil {
			return legacyTaskExecution{}, err
		}
		if p.Key != "" {
			keyed[p.Key] = append(json.RawMessage(nil), answer...)
		} else {
			ordered = append(ordered, append(json.RawMessage(nil), answer...))
		}
	}
}

// runLegacyToolTask executes a tool node outside a memoizing step so the
// innermost tool call may itself declare durable Step/Effect operations. Only
// the finished control outcome is memoized, after the node completes. Pause
// attempts are intentionally rerun, matching kernel task semantics; durable
// operations inside the tool chain prevent finished work from repeating.
func runLegacyToolTask(c durable.Ctx, pausePrefix string, env kernel.TaskEnv, fn kernel.Node, s kernel.State) (legacyTaskExecution, error) {
	var ordered []json.RawMessage
	keyed := map[string]json.RawMessage{}
	for attempt := 1; ; attempt++ {
		attemptEnv := env
		attemptEnv.Info.Attempt = attempt
		attemptEnv.Resumes = append([]json.RawMessage(nil), ordered...)
		attemptEnv.Keyed = make(map[string]json.RawMessage, len(keyed))
		for k, v := range keyed {
			attemptEnv.Keyed[k] = append(json.RawMessage(nil), v...)
		}
		var captured []Commit
		ctx := context.WithValue(c, durableCompatCtxKey{}, c)
		ctx = context.WithValue(ctx, commitCaptureKey{}, &captured)
		res, err := kernel.RunTask(ctx, attemptEnv, fn, s)
		if err != nil {
			return legacyTaskExecution{}, err
		}
		out := legacyTaskOutcome{Interrupt: (*legacyTaskPause)(res.Interrupt), Commits: captured}
		if res.Command != nil {
			out.Update = append([]kernel.Write(nil), res.Command.Update...)
			out.Goto = append([]string(nil), res.Command.Goto...)
			out.Send = append([]kernel.Send(nil), res.Command.Send...)
			out.ToParent = res.Command.ToParent
		}
		if out.Interrupt == nil {
			executed := false
			ex, err := durable.StepEntries(c, "outcome", func(context.Context) (legacyTaskOutcome, []log.Entry, error) {
				executed = true
				entries, _, _, err := messageEntries(out.Update)
				if err != nil {
					return legacyTaskOutcome{}, nil, err
				}
				return out, entries, nil
			})
			return legacyTaskExecution{outcome: ex, live: executed}, err
		}
		p := out.Interrupt
		part := p.Key
		if part == "" {
			part = fmt.Sprint(p.Index)
		}
		answer, err := durable.Await[json.RawMessage](c, pausePrefix+part, p.Value)
		if err != nil {
			return legacyTaskExecution{}, err
		}
		if p.Key != "" {
			keyed[p.Key] = append(json.RawMessage(nil), answer...)
		} else {
			ordered = append(ordered, append(json.RawMessage(nil), answer...))
		}
	}
}

type durableCompatCtxKey struct{}

func durableCompatCtx(ctx context.Context) (durable.Ctx, bool) {
	c, ok := ctx.Value(durableCompatCtxKey{}).(durable.Ctx)
	return c, ok
}
