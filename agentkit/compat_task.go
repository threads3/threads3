package agentkit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

func messageEntries(ws []kernel.Write) (es []log.Entry, ids []string, err error) {
	for _, w := range ws {
		if w.Channel != Messages.Name() {
			continue
		}
		var msgs []schema.Message
		if err := json.Unmarshal(w.Value, &msgs); err != nil {
			return nil, nil, fmt.Errorf("agentkit: messages write: %w", err)
		}
		for _, m := range msgs {
			var e log.Entry
			if m.ID == RemoveAll {
				e, err = log.Compaction.New(log.CompactionData{})
			} else {
				e, err = log.Message.New(m)
			}
			if err != nil {
				return nil, nil, err
			}
			e.ID = entryID()
			es, ids = append(es, e), append(ids, e.ID)
		}
	}
	return es, ids, nil
}

// legacyTaskOutcome is the serializable result of one kernel-style task.
// Interrupt is a pause request; the other fields mirror kernel.Command.
type legacyTaskOutcome struct {
	Update    []kernel.Write             `json:"update,omitempty"`
	Goto      []string                   `json:"goto,omitempty"`
	Send      []kernel.Send              `json:"send,omitempty"`
	ToParent  bool                       `json:"to_parent,omitempty"`
	Interrupt *legacyTaskPause           `json:"interrupt,omitempty"`
	Commits   []Commit                   `json:"commits,omitempty"`
	TaskID    string                     `json:"task_id,omitempty"`
	Step      int                        `json:"step,omitempty"`
	Preempted bool                       `json:"preempted,omitempty"`
	Journal   map[string]json.RawMessage `json:"journal,omitempty"`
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
	after   []func()
}

func runLegacyTaskExec(c durable.Ctx, name, pausePrefix string, env kernel.TaskEnv, fn kernel.Node, s kernel.State) (legacyTaskExecution, error) {
	var ordered []json.RawMessage
	keyed := map[string]json.RawMessage{}
	journal := map[string]json.RawMessage{}
	for attempt := 1; ; attempt++ {
		executed := false
		var attemptAfter []func()
		attemptEnv := env
		attemptEnv.Info.Attempt = attempt
		attemptEnv.Resumes = append([]json.RawMessage(nil), ordered...)
		attemptEnv.Keyed = make(map[string]json.RawMessage, len(keyed))
		for k, v := range keyed {
			attemptEnv.Keyed[k] = append(json.RawMessage(nil), v...)
		}
		attemptEnv.Journal = cloneRawMap(journal)
		out, err := durable.Step(c, name+"-attempt", func(ctx context.Context) (legacyTaskOutcome, error) {
			executed = true
			if dc, ok := ctx.(durable.Ctx); ok {
				ctx = context.WithValue(ctx, durableCompatCtxKey{}, dc)
			}
			attemptEnv.JournalRun = func(jctx context.Context, key string, fn func() (json.RawMessage, error)) (json.RawMessage, error) {
				dc, ok := durableCompatCtx(jctx)
				if !ok {
					return fn()
				}
				v, err := durable.Step(dc, "journal", func(context.Context) (json.RawMessage, error) {
					v, err := fn()
					if err != nil {
						return nil, durable.System(&journalFailure{err: err})
					}
					return v, nil
				})
				var jf *journalFailure
				if errors.As(err, &jf) {
					return nil, jf.err
				}
				if err == nil {
					journal[key] = append(json.RawMessage(nil), v...)
				}
				return v, err
			}
			var captured []Commit
			ctx = context.WithValue(ctx, commitCaptureKey{}, &captured)
			res, err := kernel.RunTask(ctx, attemptEnv, fn, s)
			attemptAfter = append([]func(){}, res.AfterCommit...)
			if err != nil {
				if schema.IsRetryable(err) {
					return legacyTaskOutcome{}, durable.System(err)
				}
				return legacyTaskOutcome{}, err
			}
			out := legacyTaskOutcome{Interrupt: (*legacyTaskPause)(res.Interrupt), Commits: captured, TaskID: env.Info.TaskID, Step: env.Info.Step, Journal: cloneRawMap(journal)}
			if res.Command != nil {
				out.Update = append([]kernel.Write(nil), res.Command.Update...)
				out.Goto = append([]string(nil), res.Command.Goto...)
				out.Send = append([]kernel.Send(nil), res.Command.Send...)
				out.ToParent = res.Command.ToParent
			}
			return out, nil
		})
		if err != nil {
			return legacyTaskExecution{}, err
		}
		if out.Interrupt == nil {
			return legacyTaskExecution{outcome: out, live: executed, after: attemptAfter}, nil
		}
		mergeRawMap(journal, out.Journal)
		p := out.Interrupt
		part := p.Key
		if part == "" {
			part = fmt.Sprint(p.Index)
		}
		answer, err := durable.Await[json.RawMessage](c, pausePrefix+part, p.Value)
		if err != nil {
			return legacyTaskExecution{}, err
		}
		if isPreemptAnswer(answer) {
			return legacyTaskExecution{outcome: legacyTaskOutcome{TaskID: env.Info.TaskID, Step: env.Info.Step, Preempted: true}, live: true}, nil
		}
		if p.Key != "" {
			keyed[p.Key] = append(json.RawMessage(nil), answer...)
		} else {
			ordered = append(ordered, append(json.RawMessage(nil), answer...))
		}
	}
}

type journalFailure struct{ err error }

func (e *journalFailure) Error() string { return e.err.Error() }
func (e *journalFailure) Unwrap() error { return e.err }

func cloneRawMap(in map[string]json.RawMessage) map[string]json.RawMessage {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]json.RawMessage, len(in))
	for k, v := range in {
		out[k] = append(json.RawMessage(nil), v...)
	}
	return out
}

func mergeRawMap(dst, src map[string]json.RawMessage) {
	for k, v := range src {
		dst[k] = append(json.RawMessage(nil), v...)
	}
}

var preemptAnswer = json.RawMessage(`{"$agentkit_preempted":true}`)

func isPreemptAnswer(raw json.RawMessage) bool {
	return string(raw) == string(preemptAnswer)
}

type durableCompatCtxKey struct{}

func durableCompatCtx(ctx context.Context) (durable.Ctx, bool) {
	c, ok := ctx.Value(durableCompatCtxKey{}).(durable.Ctx)
	return c, ok
}
