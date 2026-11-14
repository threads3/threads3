package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/internal/interp"
	"github.com/threads3/framework/internal/jsrt"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// InterpreterConfig enables the js_eval tool (design 21 T2, Deep Agents
// "interpreters" + programmatic tool calling): the agent writes
// JavaScript run in QuickJS compiled to WebAssembly (fastschema/qjs on
// wazero) — no host filesystem (an empty scratch directory is the only
// mount, size-capped), no network, no shell — and may call allow-listed
// tools as `await tools.name(args)`.
//
// The evaluation is deep's (internal/interp): every bridged call goes
// through the run's tool pipeline like a direct one — the tool must be in
// the run's definition and in Tools, hooks and policy decide, and each
// call has its own call record (<js_eval call>-j<n>). A call that needs
// approval pauses js_eval; the decision runs the script again, earlier
// calls answer from the journal (never executed twice) and the approved
// one executes.
//
// `state` is a JSON object kept across js_eval calls of the task (saved
// with the call's result when the script succeeds); `task(...)` starts a
// sub-agent like the task tool (identity derived from the call, so re-runs
// attach to the same child) and awaits it lazily, so
// `await Promise.all([task(a), task(b)])` runs the children concurrently.
type InterpreterConfig struct {
	// Tools is the programmatic-tool-calling allowlist (none: pure JS;
	// "*": every tool of the run's definition; "task" enables task()).
	Tools []string
	// MemoryMB caps the QuickJS heap (default 64).
	MemoryMB int
	// Timeout bounds the script's own execution time (default 20s); time
	// spent in tool calls and sub-agents does not count.
	Timeout time.Duration
	// MaxWall bounds one evaluation including tool calls and sub-agents
	// (default 30m).
	MaxWall time.Duration
	// MaxCalls bounds the bridged tool calls of one evaluation (default 100).
	MaxCalls int
	// MaxTasks bounds the task() sub-agents of one evaluation (default 16).
	MaxTasks int
}

const (
	interpName       = "js_eval"
	interpMaxCode    = 64 << 10
	interpMaxScratch = 8 << 20
	// nestedTurn marks call records made from inside another call (js_eval
	// code): they never join a turn's batch (no tool_use block of their own).
	nestedTurn = -1
)

func (e *Engine) interpTool() tool.Tool {
	ic := *e.cfg.Interpreter
	if ic.Timeout <= 0 {
		ic.Timeout = 20 * time.Second
	}
	if ic.MaxTasks <= 0 {
		ic.MaxTasks = 16
	}
	desc := "Run JavaScript (ES2023) in an isolated interpreter: no files, network or shell. The code is the body of an async function — use `return` for the result (returned as JSON) and `await`. console.log output is returned too. Use it to loop, branch, filter and aggregate without sending intermediate data back to you. `state` is a JSON object that persists across js_eval calls in this conversation (saved only when the script succeeds)."
	callable := " Tools that need the user's approval pause the script until the user decides; it then re-runs from the start (earlier tool calls are not repeated — keep the code deterministic)."
	if slices.Contains(ic.Tools, "*") {
		desc += " Your tools are callable as async functions: `await tools.<camelCaseName>({...args})` (e.g. web_search → tools.webSearch), resolving to the tool's text result." + callable
	} else if names := slices.DeleteFunc(slices.Clone(ic.Tools), func(n string) bool { return n == "task" }); len(names) > 0 {
		for i, n := range names {
			names[i] = "tools." + jsrt.Camel(n)
		}
		desc += " Callable tools (async, one object argument following the tool's schema, resolving to the tool's text result): " + strings.Join(names, ", ") + "." + callable
	}
	if slices.Contains(ic.Tools, "*") || slices.Contains(ic.Tools, "task") {
		desc += " If you have the task tool, `task({description, prompt, agent?, response_schema?})` (or `task(prompt)`) starts a sub-agent and resolves to its final report (parsed JSON with response_schema); `await Promise.all([task(a), task(b)])` runs several at once."
	}
	spec := tool.Spec{Name: interpName, Version: "1", Effect: tool.EffectReadOnly, Idempotent: true, Description: desc,
		Timeout:     tool.NoTimeout, // bounded by Timeout/MaxWall below
		InputSchema: json.RawMessage(`{"type":"object","properties":{"code":{"type":"string","description":"body of an async function; return the result"}},"required":["code"],"additionalProperties":false}`)}
	return tool.Func(spec, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var in struct {
			Code string `json:"code"`
		}
		if err := json.Unmarshal(c.Input, &in); err != nil || strings.TrimSpace(in.Code) == "" {
			return tool.TextResult("code is required", true), nil
		}
		if len(in.Code) > interpMaxCode {
			return tool.TextResult("code too long (max 64 KiB)", true), nil
		}
		ev := &jsEval{e: e, c: c, ic: ic}
		return ev.run(ctx, in.Code)
	})
}

// jsEval is one js_eval evaluation.
type jsEval struct {
	e        *Engine
	c        tool.Call
	ic       InterpreterConfig
	tasks    atomic.Int32
	children []string
	mu       sync.Mutex
	usage    *schema.Usage // the task() children's usage (nil: none)
}

func (ev *jsEval) run(ctx context.Context, code string) (tool.Result, error) {
	saved, _ := ev.e.loadInterpState(ctx, ev.c.Scope, ev.c.TaskID)
	res, err := interp.Eval(ctx, interp.Config{MemoryMB: ev.ic.MemoryMB, Timeout: ev.ic.Timeout, MaxWall: ev.ic.MaxWall, MaxCalls: ev.ic.MaxCalls,
		MaxScratch: interpMaxScratch, Tools: ev.bridged(), State: saved,
		Funcs: map[string]jsrt.Func{
			"__t3_spawn": {Fn: func(_ context.Context, args []string) (string, error) {
				if len(args) < 1 {
					return "", errors.New("bad task call")
				}
				return ev.spawn(args[0])
			}},
			"__t3_wait": {Async: true, Fn: func(ctx context.Context, args []string) (string, error) {
				if len(args) < 1 {
					return "", errors.New("bad wait")
				}
				r := ev.e.awaitTask(ctx, ev.c, args[0])
				if r.Usage != nil {
					ev.mu.Lock()
					if ev.usage == nil {
						ev.usage = &schema.Usage{Known: true}
					}
					ev.usage.Add(r.Usage)
					ev.mu.Unlock()
				}
				if r.IsError {
					return "", errors.New(schema.Text(r.Content))
				}
				return schema.Text(r.Content), nil
			}},
		},
		Prelude: `globalThis.task = (a) => {
  if (typeof a === "string") a = { prompt: a };
  a = Object.assign({ description: "sub-agent task from js_eval code" }, a);
  const id = __t3_spawn(JSON.stringify(a));
  const parse = !!a.response_schema;
  let p;
  return { then(ok, fail) { p = p || __t3_wait(id).then((r) => parse ? JSON.parse(r) : r); return p.then(ok, fail); } };
};
`}, code)
	if err != nil {
		return tool.Result{}, err // a pause: the children stay, the re-run attaches to them again
	}
	if res.IsError {
		ev.cancelChildren()
	} else if res.State != nil {
		if err := checkInterpState(res.State); err != nil {
			res = interp.Result{Text: fmt.Sprintf("state not saved: %v", err), IsError: true}
		} else if agentkit.RuntimeOf(ctx) != nil {
			agentkit.ToolWrites(ctx, interpState.Set(res.State))
		} else if err := ev.e.transact(ctx, func(tx store.Tx) error {
			return ev.e.saveInterpStateTx(ctx, tx, ev.c.Scope, ev.c.TaskID, res.State)
		}); err != nil {
			res = interp.Result{Text: fmt.Sprintf("state not saved: %v", err), IsError: true}
		}
	}
	out := tool.TextResult(res.Text, res.IsError)
	out.Usage = ev.usage
	return out, nil
}

// bridged resolves the tools code may call: the allowlist ("*" = all)
// within the run's definition; js_eval itself and the task tools are not
// callable (task() is).
func (ev *jsEval) bridged() map[string]tool.Spec {
	def, err := ev.e.runDefinition(ev.c.Scope, ev.c.RunID)
	if err != nil {
		return nil
	}
	all := slices.Contains(ev.ic.Tools, "*")
	out := map[string]tool.Spec{}
	for _, n := range def.Tools {
		if n == interpName || n == "task" || n == "task_output" || !all && !slices.Contains(ev.ic.Tools, n) {
			continue
		}
		if t, ok := ev.e.toolFor(def, n); ok {
			out[n] = t.Spec()
		}
	}
	return out
}

// spawn starts a task() sub-agent; its identity derives from the js_eval
// call and the spawn's ordinal, so a re-run attaches to the same child.
func (ev *jsEval) spawn(input string) (string, error) {
	if !slices.Contains(ev.ic.Tools, "*") && !slices.Contains(ev.ic.Tools, "task") {
		return "", fmt.Errorf("task() is not enabled for js_eval")
	}
	def, err := ev.e.runDefinition(ev.c.Scope, ev.c.RunID)
	if err != nil || !slices.Contains(def.Tools, "task") {
		return "", fmt.Errorf("task() needs the task tool, which this agent does not have")
	}
	n := ev.tasks.Add(1)
	if int(n) > ev.ic.MaxTasks {
		return "", fmt.Errorf("too many sub-agents (max %d per js_eval call)", ev.ic.MaxTasks)
	}
	var a taskArgs
	if err := json.Unmarshal([]byte(input), &a); err != nil {
		return "", fmt.Errorf("bad task arguments: %v", err)
	}
	a.RunInBackground = false
	ref, bad := ev.e.spawnTask(ev.c, a, fmt.Sprintf("%s-t%d", ev.c.CallID, n))
	if bad != nil {
		return "", fmt.Errorf("%s", schema.Text(bad.Content))
	}
	ev.children = append(ev.children, ref.RunID)
	return ref.RunID, nil
}

// cancelChildren stops the sub-agents of a failed evaluation (a paused
// one keeps them: the re-run attaches to them again).
func (ev *jsEval) cancelChildren() {
	for _, id := range ev.children {
		_ = ev.e.Cancel(WithScope(context.Background(), ev.c.Scope), id)
	}
}
