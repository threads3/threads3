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

const hostSyncChannel = "agentkit_host_sync"

type compatTask struct {
	id      string
	node    string
	overlay []kernel.Write
}

type compatTaskResult struct {
	task  compatTask
	out   legacyTaskOutcome
	live  bool
	after []func()
}

type compatCommitOutcome struct {
	Step      int      `json:"step"`
	Tasks     []string `json:"tasks"`
	Messages  []string `json:"messages,omitempty"`
	CommitID  string   `json:"commit_id,omitempty"`
	Preempted bool     `json:"preempted,omitempty"`
}

type compatTurnError struct {
	Input         int             `json:"input"`
	Message       string          `json:"message"`
	Recursion     bool            `json:"recursion,omitempty"`
	InvalidUpdate bool            `json:"invalid_update,omitempty"`
	Schema        json.RawMessage `json:"schema,omitempty"`
}

type compatInputOutcome struct {
	Writes   []wireWrite `json:"writes"`
	Messages []string    `json:"messages,omitempty"`
}

// compatLoop is the durable-native form of the agent session loop. State
// lives in workflow memory and is reconstructed by replay; every node outcome
// and the message entries it commits are durable records.
func (a *Agent) compatLoop(c durable.Ctx, thread string, kcfg kernel.Config, emit func(kernel.Event) error) error {
	state := kernel.State{}
	for inputNo := 0; ; inputNo++ {
		in, err := durable.Await[[]wireWrite](c, fmt.Sprintf("agentkit/input/%d", inputNo), map[string]string{"kind": "agentkit_input"})
		if err != nil {
			return err
		}
		ws, err := durable.StepEntries(c, "input", func(ctx context.Context) (compatInputOutcome, []log.Entry, error) {
			entries, ids, err := messageEntries(fromWire(in))
			if err != nil {
				return compatInputOutcome{}, nil, err
			}
			return compatInputOutcome{Writes: in, Messages: ids}, entries, nil
		})
		if err != nil {
			return err
		}
		writes := fromWire(ws.Writes)
		kept := writes[:0]
		for _, w := range writes {
			if w.Channel == hostSyncChannel {
				var base []schema.Message
				if err := json.Unmarshal(w.Value, &base); err != nil {
					return durable.System(fmt.Errorf("agentkit: host sync: %w", err))
				}
				state = state.With(Messages.Set(base))
				continue
			}
			kept = append(kept, w)
		}
		state, err = state.Apply(a.channels, kept...)
		if err != nil {
			return err
		}
		state, err = a.runCompatGraph(c, thread, inputNo, state, kcfg, emit)
		if err != nil {
			if durable.IsSystemError(err) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			turnErr := compatTurnError{Input: inputNo, Message: err.Error(), Recursion: errors.Is(err, kernel.ErrRecursionLimit), InvalidUpdate: errors.Is(err, kernel.ErrInvalidUpdate)}
			var se *schema.Error
			if errors.As(err, &se) {
				turnErr.Schema, _ = json.Marshal(se)
			}
			if _, recordErr := durable.Step(c, "turn-error", func(context.Context) (compatTurnError, error) {
				return turnErr, nil
			}); recordErr != nil {
				return recordErr
			}
		}
	}
}

func (a *Agent) runCompatGraph(c durable.Ctx, thread string, inputNo int, state kernel.State, kcfg kernel.Config, emit func(kernel.Event) error) (kernel.State, error) {
	taskID := func(step int, node string, index int) string {
		return fmt.Sprintf("%d/%d:%s:%d", inputNo, step, node, index)
	}
	pending := []compatTask{{id: taskID(0, a.topo.start, 0), node: a.topo.start}}
	for step := 1; len(pending) > 0; step++ {
		if step > a.cfg.limit {
			return state, kernel.ErrRecursionLimit
		}
		results := make([]compatTaskResult, len(pending))
		if len(pending) == 1 {
			out, err := a.runCompatTask(c, thread, pending[0], state, step, kcfg, emit)
			if err != nil {
				return state, err
			}
			results[0] = compatTaskResult{task: pending[0], out: out.outcome, live: out.live, after: out.after}
		} else {
			futures := make([]durable.Future[compatTaskResult], len(pending))
			for i, t := range pending {
				task := t
				futures[i] = durable.Go(c, "task", func(c durable.Ctx) (compatTaskResult, error) {
					out, err := a.runCompatTask(c, thread, task, state, step, kcfg, emit)
					return compatTaskResult{task: task, out: out.outcome, live: out.live, after: out.after}, err
				})
			}
			for i, f := range futures {
				res, err := f.Wait()
				if err != nil {
					return state, err
				}
				results[i] = res
			}
		}

		preempted := false
		for _, res := range results {
			preempted = preempted || res.out.Preempted
		}
		var stepWrites []kernel.Write
		if !preempted {
			for _, res := range results {
				stepWrites = append(stepWrites, res.out.Update...)
			}
		}
		nextState, applyErr := state.Apply(a.channels, stepWrites...)
		if applyErr != nil {
			return state, applyErr
		}

		commitLive := false
		commitMeta, err := durable.StepEntries(c, "commit", func(context.Context) (compatCommitOutcome, []log.Entry, error) {
			commitLive = true
			meta := compatCommitOutcome{Step: step, Preempted: preempted, CommitID: entryID()}
			var entries []log.Entry
			for _, res := range results {
				meta.Tasks = append(meta.Tasks, res.task.id)
				if preempted {
					continue
				}
				mes, ids, err := messageEntries(res.out.Update)
				if err != nil {
					return compatCommitOutcome{}, nil, err
				}
				meta.Messages = append(meta.Messages, ids...)
				entries = append(entries, mes...)
			}
			marker := recCommit.MustNew(commitRec{Tasks: append([]string(nil), meta.Tasks...)})
			marker.ID = meta.CommitID
			entries = append(entries, marker)
			return meta, entries, nil
		})
		if err != nil {
			return state, err
		}

		if !preempted {
			for _, res := range results {
				for _, fn := range res.after {
					fn()
				}
			}
		}

		if fn := a.cfg.commitObserver; fn != nil && !preempted && commitLive {
			liveStep := commitLive
			for _, res := range results {
				for _, cm := range res.out.Commits {
					cm.Thread = thread
					cm.EntryID = commitMeta.CommitID
					cm.Replay = !liveStep
					if err := fn(c, cm); err != nil {
						EmitNote(c, Note{Middleware: "agentkit", Hook: "commit_observer", Note: err.Error()})
					}
				}
			}
		}

		state = nextState

		if preempted {
			return state, nil
		}

		var next []compatTask
		plain := map[string]bool{}
		addPlain := func(node string) {
			if node == kernel.END || plain[node] {
				return
			}
			plain[node] = true
			next = append(next, compatTask{id: taskID(step, node, 0), node: node})
		}
		sendNo := 0
		addSend := func(s kernel.Send) {
			if s.Node == kernel.END {
				return
			}
			next = append(next, compatTask{id: taskID(step, s.Node, sendNo), node: s.Node, overlay: s.Update})
			sendNo++
		}
		for _, res := range results {
			switch {
			case len(res.out.Send) > 0:
				for _, s := range res.out.Send {
					addSend(s)
				}
			case len(res.out.Goto) > 0:
				for _, node := range res.out.Goto {
					addPlain(node)
				}
			default:
				if res.task.node == a.topo.sendFrom {
					for _, s := range a.topo.route(state) {
						addSend(s)
					}
					continue
				}
				for _, node := range a.topo.edges[res.task.node] {
					addPlain(node)
				}
			}
		}
		pending = next
	}
	return state, nil
}

func (a *Agent) runCompatTask(c durable.Ctx, thread string, task compatTask, state kernel.State, step int, kcfg kernel.Config, emit func(kernel.Event) error) (legacyTaskExecution, error) {
	view := state
	if len(task.overlay) > 0 {
		view = view.With(task.overlay...)
	}
	env := kernel.TaskEnv{
		Info:    kernel.TaskInfo{ThreadID: thread, CheckpointID: fmt.Sprint(step), TaskID: task.id, Node: task.node, Step: step, StepsLeft: max(0, a.cfg.limit-step)},
		Context: kcfg.Context,
		Store:   a.cfg.store,
	}
	if emit != nil {
		env.Emit = func(ev kernel.Event) {
			ev.Node, ev.TaskID = task.node, task.id
			_ = emit(ev)
		}
	}
	fn := a.topo.nodes[task.node]
	if fn == nil {
		return legacyTaskExecution{}, fmt.Errorf("agentkit: unknown node %q", task.node)
	}
	var out legacyTaskExecution
	var err error
	out, err = runLegacyTaskExec(c, "task", task.id+"#", env, fn, view)
	if err == nil && out.live && emit != nil && len(out.outcome.Update) > 0 {
		_ = emit(kernel.Event{Kind: kernel.EventUpdates, Step: step, Node: task.node, TaskID: task.id, Writes: out.outcome.Update})
	}
	return out, err
}
