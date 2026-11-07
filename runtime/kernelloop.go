package runtime

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/checkpoint"
	"github.com/threads3/framework/kernel/checkpoint/storesaver"
	"github.com/threads3/framework/store"
)

// The agent turn loop as a kernel graph (P3c, step 1). The nodes are the
// engine's own step functions, so behaviour is the worker's exactly:
//
//	START → boundary ─exec→ exec ─Send per call→ call… ─→ exec (next group) ─none→ boundary
//	                 ├model→ prepare → model → commit ─┬→ boundary
//	                 │       (each may end the turn)   └→ END (run finished)
//	                 ├loop─→ boundary
//	                 ├wrapup→ wrapup → END
//	                 └exit─→ END
//
// Durability lives in the domain tables: every step function re-reads the
// run and is safe to re-enter, and a new worker starts the graph from
// START (boundary) — so the thread is in process (turnSaver), with one
// exception: the checkpoint that holds a model reply about to be
// committed (Next = commit) is also kept in the store. A worker that dies
// there (crash, engine close) resumes at commit with the recorded reply
// instead of calling the model again; commitTurn applies it only while
// the run still stands at the context the reply answers.

var (
	loopScope   = kernel.NewChannel[string]("scope")
	loopRun     = kernel.NewChannel[string]("run_id")
	loopStep    = kernel.NewChannel[workerStep]("step")
	loopVersion = kernel.NewChannel[int64]("version")
	// loopReply is the model node's outcome (callTurn)
	loopReply = kernel.NewChannel[*turnReply]("reply")
	// loopCall is the private overlay of one "call" task
	loopCall = kernel.NewChannel[store.CallRecord]("call")
)

type activityKey struct{}

// turnVars carries the prepared request from prepare to model and commit,
// in process (the request and the middleware state are not serializable).
type turnVars struct {
	prep *turnPrep
}

// loopSaverScope partitions the stored turn-loop threads (kernel tables).
const loopSaverScope = "kernel-loop"

// loopThread names a run's turn-loop thread.
func loopThread(scope, runID string) string { return scope + "/" + runID }

// turnSaver is the turn loop's checkpointer: threads in memory, and the
// checkpoints whose next task is "commit" in the store as well (deleted
// again once the thread moves past them).
type turnSaver struct {
	*checkpoint.Memory
	st      *storesaver.Saver
	durable sync.Map // thread → a store copy exists
}

func newTurnSaver(st store.Store) *turnSaver {
	return &turnSaver{Memory: checkpoint.NewMemory(), st: storesaver.New(st, loopSaverScope, storesaver.WithoutLeases())}
}

func pendingCommit(cp *checkpoint.Checkpoint) bool {
	return len(cp.Next) == 1 && cp.Next[0].Node == "commit"
}

func (s *turnSaver) Put(ctx context.Context, cp checkpoint.Checkpoint) error {
	if err := s.Memory.Put(ctx, cp); err != nil {
		return err
	}
	if pendingCommit(&cp) {
		s.durable.Store(cp.ThreadID, true)
		return s.st.Put(ctx, cp)
	}
	if _, ok := s.durable.LoadAndDelete(cp.ThreadID); ok {
		return s.st.DeleteThread(ctx, cp.ThreadID)
	}
	return nil
}

// resume seeds the in-memory thread with a stored pending commit; false
// when there is none (the worker starts from START).
func (s *turnSaver) resume(ctx context.Context, thread string) (bool, error) {
	cp, err := s.st.Get(ctx, thread, "")
	if errors.Is(err, checkpoint.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	s.durable.Store(thread, true)
	if !pendingCommit(cp) {
		return false, nil // the next Put deletes it
	}
	return true, s.Memory.Put(ctx, *cp)
}

// release drops the in-memory thread when its worker ends; the store copy
// is kept only when the engine is closing (the next Open resumes it).
func (s *turnSaver) release(ctx context.Context, thread string, keep bool) {
	_ = s.Memory.DeleteThread(ctx, thread)
	if keep {
		s.durable.Delete(thread)
		return
	}
	if _, ok := s.durable.LoadAndDelete(thread); ok {
		_ = s.st.DeleteThread(ctx, thread)
	}
}

type turnKey struct{}

func turn(ctx context.Context) *turnVars { return ctx.Value(turnKey{}).(*turnVars) }

// exitTo routes a finished step: END when the worker leaves, else boundary.
func exitTo(exit bool) string {
	if exit {
		return kernel.END
	}
	return "boundary"
}

// loopState is the engine's kernel turn-loop graph and its thread store.
type loopState struct {
	loop      *kernel.Runnable
	graphLoop *kernel.Runnable // workflow runs (kernelgraph.go)
	loopSaver *turnSaver
	loopSteps atomic.Int64 // boundary node executions (observability, tests)
}

// buildLoop compiles the turn-loop graph once per engine.
func (e *Engine) buildLoop() (*kernel.Runnable, error) {
	ids := func(s kernel.State) (string, string) { return loopScope.Get(s), loopRun.Get(s) }
	activity := func(ctx context.Context) *time.Time { return ctx.Value(activityKey{}).(*time.Time) }
	g := kernel.New(loopScope, loopRun, loopStep, loopVersion, loopReply, loopCall).
		AddNode("boundary", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			scope, runID := ids(s)
			e.loopSteps.Add(1)
			step, version, err := e.boundary(ctx, scope, runID, activity(ctx))
			if err != nil {
				return nil, err
			}
			if step == stepExit || step == stepLoop {
				e.publishRunEvents(scope, runID)
			}
			return kernel.Update(loopStep.Set(step), loopVersion.Set(version)), nil
		}).
		// exec plans the next group of prepared calls (executeBatch's
		// grouping): one kernel task per call, a read_only group in
		// parallel (WithMaxConcurrency), every other call alone — then
		// back to exec for the next group, to boundary when none is left.
		AddNode("exec", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			scope, runID := ids(s)
			if ctx.Err() != nil || e.ctx.Err() != nil {
				return nil, ctx.Err()
			}
			groups, err := e.preparedGroups(ctx, scope, runID)
			if err != nil {
				return nil, err
			}
			e.publishRunEvents(scope, runID)
			if len(groups) == 0 {
				return kernel.Goto("boundary"), nil
			}
			cmd := &kernel.Command{}
			for _, c := range groups[0] {
				cmd.Send = append(cmd.Send, kernel.Send{Node: "call", Update: []kernel.Write{loopCall.Set(c)}})
			}
			return cmd, nil
		}).
		AddNode("call", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			scope, runID := ids(s)
			return nil, e.executeOne(ctx, scope, runID, loopCall.Get(s))
		}).
		AddEdge("call", "exec").
		// a model turn: prepare (request + before_model) → model (the call
		// + after_model, prepare_tool_call, pre hooks) → commit (decision
		// tx). Each ends the turn early by routing to boundary or END.
		AddNode("prepare", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			scope, runID := ids(s)
			tv := turn(ctx)
			p, exit := e.prepareTurn(ctx, scope, runID, loopVersion.Get(s), activity(ctx))
			if p == nil {
				e.publishRunEvents(scope, runID)
				return kernel.Goto(exitTo(exit)), nil
			}
			tv.prep = p
			return kernel.Goto("model"), nil
		}).
		// model's reply is checkpointed (loopReply); the checkpoint before
		// commit is the one turnSaver keeps in the store
		AddNode("model", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			tv := turn(ctx)
			if tv.prep == nil {
				return kernel.Goto("boundary"), nil // unreachable: prepare ran in this worker
			}
			r := e.callTurn(ctx, tv.prep)
			if r == nil {
				e.publishRunEvents(tv.prep.scope, tv.prep.runID)
				tv.prep = nil
				return kernel.Goto(kernel.END), nil
			}
			return kernel.Goto("commit", loopReply.Set(r)), nil
		}).
		AddNode("commit", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			scope, runID := ids(s)
			tv := turn(ctx)
			p := tv.prep
			tv.prep = nil
			if h := e.cfg.testHooks; h != nil && h.beforeCommit != nil {
				h.beforeCommit(ctx, runID)
			}
			if e.ctx.Err() != nil {
				return nil, e.ctx.Err() // closing: the stored reply waits for the next Open
			}
			if p == nil {
				// resumed from the store by a new worker
				var err error
				if p, err = e.resumedPrep(ctx, scope, runID, loopVersion.Get(s)); err != nil {
					return nil, err
				}
			}
			exit := e.commitTurn(ctx, p, loopReply.Get(s), activity(ctx))
			e.publishRunEvents(scope, runID)
			if e.ctx.Err() != nil {
				return nil, e.ctx.Err() // a kept copy is harmless: commitTurn re-checks the context
			}
			return kernel.Goto(exitTo(exit)), nil
		}).
		AddNode("wrapup", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			scope, runID := ids(s)
			e.wrapUpTurn(ctx, scope, runID, loopVersion.Get(s), activity(ctx))
			e.publishRunEvents(scope, runID)
			return nil, nil
		}).
		AddEdge(kernel.START, "boundary").
		AddConditionalEdges("boundary", func(s kernel.State) string {
			switch loopStep.Get(s) {
			case stepExec:
				return "exec"
			case stepModel:
				return "prepare"
			case stepLoop:
				return "boundary"
			case stepWrapUp:
				return "wrapup"
			}
			return kernel.END
		}, "exec", "prepare", "boundary", "wrapup", kernel.END).
		AddEdge("wrapup", kernel.END)
	// the engine enforces budgets (max_turns, time, tokens); the graph has
	// no step limit of its own
	return g.Compile(kernel.WithRecursionLimit(1<<30), kernel.WithCheckpointer(e.loopSaver),
		kernel.WithMaxConcurrency(maxParallelReadOnly))
}

// kernelWorker is the worker's turn loop driven by the kernel graph.
func (e *Engine) kernelWorker(ctx context.Context, scope, runID string, activity *time.Time) {
	ctx = context.WithValue(ctx, activityKey{}, activity)
	ctx = context.WithValue(ctx, turnKey{}, &turnVars{})
	// the thread lives as long as this worker (see above)
	thread := loopThread(scope, runID)
	defer func() { e.loopSaver.release(context.WithoutCancel(ctx), thread, e.ctx.Err() != nil) }()
	resumed, err := e.loopSaver.resume(ctx, thread)
	if err == nil {
		in := kernel.Values(loopScope.Set(scope), loopRun.Set(runID))
		if resumed {
			in = nil // continue at the stored commit
		}
		_, err = e.loop.Invoke(ctx, kernel.Thread(thread), in)
	}
	if err == nil {
		return
	}
	if e.ctx.Err() != nil || ctx.Err() != nil {
		return // engine closing / run cancelled
	}
	var ne *kernel.NodeError
	step := "kernel"
	if errors.As(err, &ne) {
		step, err = ne.Node, ne.Err
	}
	e.log.Error(step, "run", runID, "err", err)
	e.failRun(scope, runID, err)
}
