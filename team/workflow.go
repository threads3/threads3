package team

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/tool"
)

// Result is the text outcome of one workflow step or delegated agent.
type Result struct {
	Agent  string `json:"agent"`
	Output string `json:"output"`
	Thread string `json:"thread"`
	// Pending lists delegated-agent waits before the workflow pauses for
	// external resolution. It is empty in a completed delegation.
	Pending []string `json:"pending,omitempty"`
}

type iterationKey struct{}

// Workflow is a durable multi-agent workflow. Run it inside durable.Run (or
// compose it in another durable workflow); every delegated model turn is
// memoized as a durable step and every agent executes on an isolated thread.
type Workflow func(c durable.Ctx, input string) (Result, error)

func workflowThread(parts ...string) string {
	h := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return "team/" + hex.EncodeToString(h[:8])
}

func workflowResult(name, thread string, res *agent.Result) Result {
	out := Result{Agent: name, Output: resultText(res), Thread: thread}
	if res != nil {
		for _, p := range res.Pending {
			out.Pending = append(out.Pending, p.Key)
		}
	}
	return out
}

// PendingAgent is the prompt of a workflow wait caused by a delegated agent
// pause. Resolve the child thread (approval or reconciliation), then answer
// the workflow wait with true to continue or false to fail the delegation.
type PendingAgent struct {
	Thread  string   `json:"thread"`
	Pending []string `json:"pending,omitempty"`
}

func invokeAgent(c durable.Ctx, key, name string, a *agent.Agent, input string) (Result, error) {
	iteration := "root"
	if v, ok := c.Value(iterationKey{}).(int); ok {
		iteration = fmt.Sprint(v)
	}
	thread := workflowThread(c.Thread(), iteration, key, input)
	res, err := durable.Step(c, key, func(ctx context.Context) (Result, error) {
		in := agent.Prompt(input)
		in.Key = "team:" + key
		res, err := a.Invoke(ctx, thread, in)
		if err != nil {
			return Result{}, err
		}
		return workflowResult(name, thread, res), nil
	})
	if err != nil {
		return Result{}, err
	}
	for pause := 0; len(res.Pending) != 0; pause++ {
		keys := make([]string, 0, len(res.Pending))
		keys = append(keys, res.Pending...)
		proceed, err := durable.Await[bool](c, fmt.Sprintf("%s.%s.pending.%d", key, iteration, pause), PendingAgent{Thread: thread, Pending: keys})
		if err != nil {
			return Result{}, err
		}
		if !proceed {
			return Result{}, fmt.Errorf("team: delegated agent %s was not allowed to continue", thread)
		}
		res, err = durable.Step(c, fmt.Sprintf("%s.continue.%d", key, pause), func(ctx context.Context) (Result, error) {
			next, err := a.Continue(ctx, thread)
			if err != nil {
				return Result{}, err
			}
			return workflowResult(name, thread, next), nil
		})
		if err != nil {
			return Result{}, err
		}
	}
	return res, nil
}

// Sequential runs agents in order; each agent receives the previous agent's
// text output. The first agent receives the workflow input.
func Sequential(name string, agents ...*agent.Agent) Workflow {
	if len(agents) == 0 {
		return func(durable.Ctx, string) (Result, error) {
			return Result{}, errors.New("team: sequential workflow has no agents")
		}
	}
	return func(c durable.Ctx, input string) (Result, error) {
		cur := input
		var last Result
		for i, a := range agents {
			if a == nil {
				return Result{}, fmt.Errorf("team: nil sequential agent %d", i)
			}
			res, err := invokeAgent(c, fmt.Sprintf("%s.sequential.%d", name, i), fmt.Sprintf("%s-%d", name, i), a, cur)
			if err != nil {
				return Result{}, err
			}
			cur, last = res.Output, res
		}
		return last, nil
	}
}

// Merge combines parallel branch results. It must be deterministic.
type Merge func(results []Result) (Result, error)

// Parallel runs every agent on the same input in isolated child threads and
// combines their results with merge. Go's type system cannot express the
// design's trailing team.Merge option after a variadic agent list, so merge
// is an explicit second argument.
func Parallel(name string, merge Merge, agents ...*agent.Agent) Workflow {
	if merge == nil {
		merge = func(results []Result) (Result, error) {
			if len(results) == 0 {
				return Result{}, nil
			}
			var b strings.Builder
			for i, r := range results {
				if i != 0 {
					b.WriteByte('\n')
				}
				b.WriteString(r.Output)
			}
			return Result{Agent: name, Output: b.String()}, nil
		}
	}
	return func(c durable.Ctx, input string) (Result, error) {
		futs := make([]durable.Future[Result], len(agents))
		for i, a := range agents {
			i, a := i, a
			futs[i] = durable.Go(c, fmt.Sprintf("%s.parallel.%d", name, i), func(c durable.Ctx) (Result, error) {
				if a == nil {
					return Result{}, fmt.Errorf("team: nil parallel agent %d", i)
				}
				return invokeAgent(c, fmt.Sprintf("%s.parallel-agent.%d", name, i), fmt.Sprintf("%s-%d", name, i), a, input)
			})
		}
		results := make([]Result, len(futs))
		for i := range futs {
			res, err := futs[i].Wait()
			if err != nil {
				return Result{}, err
			}
			results[i] = res
		}
		return durable.Step(c, name+".merge", func(context.Context) (Result, error) {
			return merge(append([]Result(nil), results...))
		})
	}
}

// Loop reruns body until until reports true or max iterations is reached.
func Loop(name string, body Workflow, until func(Result) bool, max int) Workflow {
	if max <= 0 {
		max = 1
	}
	return func(c durable.Ctx, input string) (Result, error) {
		cur := input
		var last Result
		for i := 0; i < max; i++ {
			res, err := durable.Step(c, fmt.Sprintf("%s.loop.%d", name, i), func(ctx context.Context) (Result, error) {
				dc, ok := durable.FromContext(ctx)
				if !ok {
					return Result{}, errors.New("team: loop body outside durable execution")
				}
				return body(dc.WithValue(iterationKey{}, i), cur)
			})
			if err != nil {
				return Result{}, err
			}
			last, cur = res, res.Output
			if until != nil && until(res) {
				return res, nil
			}
		}
		return last, nil
	}
}

// WorkerTools exposes workers as AgentTool instances for a supervisor agent.
// Configure the supervisor with these tools; Supervisor then invokes it.
func WorkerTools(workers map[string]*agent.Agent) ([]tool.Tool, error) {
	if len(workers) == 0 {
		return nil, errors.New("team: no workers")
	}
	names := make([]string, 0, len(workers))
	for name, a := range workers {
		if a == nil {
			return nil, fmt.Errorf("team: nil worker %q", name)
		}
		names = append(names, name)
	}
	for i := 1; i < len(names); i++ {
		for j := i; j > 0 && names[j] < names[j-1]; j-- {
			names[j], names[j-1] = names[j-1], names[j]
		}
	}
	out := make([]tool.Tool, 0, len(names))
	for _, name := range names {
		out = append(out, AgentTool("ask_"+strings.NewReplacer("-", "_", " ", "_").Replace(name), "Delegate work to the "+name+" worker.", workers[name]))
	}
	return out, nil
}

// Supervisor invokes supervisor once. The supervisor is expected to have been
// configured with WorkerTools(workers), so nested delegation uses AgentTool
// and remains recoverable through the child-thread results it returns.
func Supervisor(name string, supervisor *agent.Agent, workers map[string]*agent.Agent) Workflow {
	if len(workers) == 0 {
		return func(durable.Ctx, string) (Result, error) {
			return Result{}, errors.New("team: supervisor workflow has no workers")
		}
	}
	return func(c durable.Ctx, input string) (Result, error) {
		if supervisor == nil {
			return Result{}, errors.New("team: nil supervisor")
		}
		return invokeAgent(c, name+".supervisor", name, supervisor, input)
	}
}

// PlanExecute asks planner for a plan, executor to execute it, and optionally
// replanner to revise or finish. A replanner answer beginning with "DONE"
// ends the loop; otherwise its answer replaces the plan. max bounds iterations
// (default three).
func PlanExecute(name string, planner, executor, replanner *agent.Agent, max int) Workflow {
	if max <= 0 {
		max = 3
	}
	return func(c durable.Ctx, input string) (Result, error) {
		if planner == nil || executor == nil {
			return Result{}, errors.New("team: planner and executor are required")
		}
		plan, err := invokeAgent(c, name+".plan", name+"-planner", planner, input)
		if err != nil {
			return Result{}, err
		}
		current := plan.Output
		var last Result
		for i := 0; i < max; i++ {
			execInput := "Goal:\n" + input + "\n\nPlan:\n" + current
			last, err = invokeAgent(c, fmt.Sprintf("%s.execute.%d", name, i), name+"-executor", executor, execInput)
			if err != nil {
				return Result{}, err
			}
			if replanner == nil {
				return last, nil
			}
			replan, err := invokeAgent(c, fmt.Sprintf("%s.replan.%d", name, i), name+"-replanner", replanner,
				"Goal:\n"+input+"\n\nPlan:\n"+current+"\n\nExecution result:\n"+last.Output+"\n\nReply DONE when complete, otherwise provide the revised plan.")
			if err != nil {
				return Result{}, err
			}
			if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(replan.Output)), "DONE") {
				return last, nil
			}
			current = replan.Output
		}
		return last, nil
	}
}
