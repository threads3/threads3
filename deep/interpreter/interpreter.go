// Package interpreter is the code interpreter of deep agents (Deep
// Agents' interpreters): an `eval` tool running JavaScript in a sandboxed
// QuickJS runtime (WebAssembly, no filesystem or network) with
// programmatic tool calls — tools.<camelName>(args), through the agent's
// wrap_tool_call chain incl. approvals — dynamic sub-agents (task(...))
// and a `state` object kept per thread.
//
//	a, err := deep.New(m, deep.WithInterpreter(interpreter.New(interpreter.Config{Tools: []string{"*"}})))
//
// It is a package of its own so that agents without it do not link the
// interpreter runtime.
package interpreter

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/deep/interpreter/internal/interp"
	"github.com/threads3/threads3/deep/interpreter/internal/jsrt"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

// Config configures the interpreter.
type Config struct {
	// Tools callable from code as tools.<camelName>(args): names, or "*"
	// for every read-only tool of the agent. Tools that are not read-only
	// must be named explicitly. Calls from code go through the agent's
	// wrap_tool_call chain (agent.CallTool): a tool under human approval
	// pauses the evaluation, which runs again once answered (finished
	// calls answer from the journal, never twice).
	Tools []string
	// Timeout bounds the script's own time per evaluation (default 20s;
	// tool calls and sub-agents do not count), MaxWall the whole
	// evaluation (default 30m), MemoryMB the heap (default 64), MaxCalls
	// the tool calls per evaluation (default 100).
	Timeout  time.Duration
	MaxWall  time.Duration
	MemoryMB int
	MaxCalls int
}

type interpreterState struct {
	State json.RawMessage `json:"state"`
}

var interpStateEntry = log.Register[interpreterState]("deep.interpreter_state", func(interpreterState) error { return nil })

func interpreterStateOf(entries []log.Entry) json.RawMessage {
	for i := len(entries) - 1; i >= 0; i-- {
		if !interpStateEntry.Is(entries[i]) {
			continue
		}
		st, err := interpStateEntry.Decode(entries[i])
		if err == nil {
			return st.State
		}
	}
	return nil
}

// New returns the interpreter for deep.WithInterpreter.
func New(cfg Config) deep.Interpreter { return factory(cfg) }

type factory Config

func (f factory) Middleware(env deep.InterpreterEnv) agent.Middleware {
	approval := env.NeedsApproval
	if approval == nil {
		approval = func(string) bool { return false }
	}
	return newInterpreter(Config(f), env.Tools, approval, env.Task)
}

type interpreter struct {
	cfg   Config
	tools map[string]tool.Tool // bridged, by name
	// task runs task() targets (nil = none)
	task func(ctx context.Context, c tool.Call, req deep.TaskRequest) (tool.Result, error)
}

func (in *interpreter) Name() string { return deep.NameInterpreter }
func (in *interpreter) Prompt(agent.PromptContext) string {
	var names []string
	for _, n := range slices.Sorted(maps.Keys(in.tools)) {
		names = append(names, "tools."+jsrt.Camel(n))
	}
	p := "## Code\nUse `eval` to run JavaScript (the body of an async function; `return` a JSON-serializable result, console.log is captured) for loops, batching and data transformation. Intermediate values stay out of your context — return only what you need. `state` is an object kept across eval calls of this conversation. No filesystem or network."
	if len(names) > 0 {
		p += " Callable tools (await them, they take one argument object and return text): " + strings.Join(names, ", ") + "."
	}
	if in.task != nil {
		p += " `await task({description, subagentType, responseSchema?})` runs a sub-agent and returns its report (with responseSchema: the parsed object). task() calls started together run in parallel: `await Promise.all(items.map((x) => task({...})))` fans work out."
	}
	return p
}

func (in *interpreter) Tools() []tool.Tool {
	type evalIn struct {
		Code string `json:"code" desc:"JavaScript: the body of an async function"`
	}
	// Nested writes are individually durable operations; evaluation itself is
	// deterministic replayable computation, so eval stays idempotent.
	return []tool.Tool{tool.Typed(tool.Spec{Name: "eval", Version: "1", Effect: tool.EffectReadOnly, Idempotent: true, PreserveSecretTemplates: true,
		Description: "Run JavaScript in a sandboxed interpreter (no filesystem or network); returns console output and the returned value."},
		func(ctx context.Context, c tool.Call, a evalIn) (tool.Result, error) { return in.eval(ctx, c, a.Code) })}
}

func (in *interpreter) eval(ctx context.Context, c tool.Call, code string) (tool.Result, error) {
	var saved json.RawMessage
	if rt := agent.RuntimeOf(ctx); rt != nil {
		saved = interpreterStateOf(rt.Entries)
	}
	specs := map[string]tool.Spec{}
	for n, t := range in.tools {
		specs[n] = t.Spec()
	}
	var tasks atomic.Int32
	res, err := interp.Eval(ctx, interp.Config{MemoryMB: in.cfg.MemoryMB, Timeout: in.cfg.Timeout, MaxWall: in.cfg.MaxWall, MaxCalls: in.cfg.MaxCalls,
		Tools: specs, State: saved,
		Funcs: map[string]jsrt.Func{"__deep_tasks": {Async: true, Fn: func(ctx context.Context, args []string) (string, error) {
			if in.task == nil || len(args) < 1 {
				return "", errors.New("task() is not available")
			}
			var batch []interpTaskIn
			if err := json.Unmarshal([]byte(args[0]), &batch); err != nil {
				return "", errors.New("task() needs {description, subagentType}")
			}
			// call ids in call order (deterministic: a re-run continues the
			// same child threads), then the batch runs concurrently
			calls := make([]tool.Call, len(batch))
			for i := range batch {
				calls[i] = c
				calls[i].CallID = fmt.Sprintf("%s-t%d", c.CallID, tasks.Add(1))
			}
			return in.runTasks(ctx, calls, batch)
		}}},
		Prelude: taskPrelude,
	}, code)
	if err != nil {
		var pause interp.Pause
		if errors.As(err, &pause) {
			panic(pause.Value)
		}
		return tool.Result{}, err
	}
	if res.State != nil {
		e, err := interpStateEntry.New(interpreterState{State: res.State})
		if err != nil {
			return tool.Result{}, err
		}
		if err := agent.WriteEntries(ctx, e); err != nil {
			return tool.Result{}, err
		}
	}
	return tool.TextResult(res.Text, res.IsError), nil
}

// newInterpreter resolves the bridged tools.
func newInterpreter(cfg Config, agentTools []tool.Tool, approval func(string) bool,
	task func(context.Context, tool.Call, deep.TaskRequest) (tool.Result, error)) *interpreter {
	if cfg.MaxCalls <= 0 {
		cfg.MaxCalls = 100
	}
	in := &interpreter{cfg: cfg, tools: map[string]tool.Tool{}, task: task}
	all := slices.Contains(cfg.Tools, "*")
	for _, t := range agentTools {
		sp := t.Spec()
		named := slices.Contains(cfg.Tools, sp.Name)
		if sp.Name == "eval" || (!named && !(all && sp.Effect == tool.EffectReadOnly && !approval(sp.Name))) {
			continue
		}
		in.tools[sp.Name] = t
	}
	return in
}

// taskPrelude defines task(): calls made before the script next awaits
// are queued and flushed as one batch (a microtask), so
// Promise.all(items.map(task)) runs the sub-agents concurrently while a
// plain `await task(...)` is a batch of one.
const taskPrelude = `(() => {
  let queue = [];
  const flush = async () => {
    const batch = queue; queue = [];
    let out;
    try {
      out = JSON.parse(await __deep_tasks(JSON.stringify(batch.map((b) => b.spec))));
    } catch (e) {
      batch.forEach((b) => b.reject(e));
      return;
    }
    out.forEach((r, i) => {
      if (r.error !== undefined) batch[i].reject(new Error(r.error));
      else batch[i].resolve(r.json ? JSON.parse(r.value) : r.value);
    });
  };
  globalThis.task = (a) => new Promise((resolve, reject) => {
    if (queue.length === 0) Promise.resolve().then(flush);
    queue.push({spec: typeof a === 'string' ? {description: a} : a, resolve, reject});
  });
})();
`

// interpTaskIn is task()'s argument: Deep Agents' camelCase names, the
// task tool's snake_case ones accepted too.
type interpTaskIn struct {
	Description     string          `json:"description"`
	SubagentType    string          `json:"subagentType"`
	SubagentTypeAlt string          `json:"subagent_type"`
	ResponseSchema  json.RawMessage `json:"responseSchema"`
	ResponseAlt     json.RawMessage `json:"response_schema"`
}

// maxParallelTasks bounds the sub-agents one batch runs at once.
const maxParallelTasks = 4

type taskOutcome struct {
	Value string `json:"value,omitempty"`
	JSON  bool   `json:"json,omitempty"`
	Error string `json:"error,omitempty"`
}

// runTasks runs a task() batch, at most maxParallelTasks at a time. A
// sub-agent waiting for a person pauses the eval call (the first such
// pause, in call order; the others ask again on the re-run, where the
// finished ones answer from their threads).
func (in *interpreter) runTasks(ctx context.Context, calls []tool.Call, batch []interpTaskIn) (string, error) {
	out := make([]taskOutcome, len(batch))
	pauses := make([]any, len(batch))
	sem := make(chan struct{}, maxParallelTasks)
	var wg sync.WaitGroup
	for i, b := range batch {
		ti := deep.TaskRequest{Description: b.Description, Agent: cmp.Or(b.SubagentType, b.SubagentTypeAlt, deep.GeneralPurpose),
			ResponseSchema: b.ResponseSchema}
		if len(ti.ResponseSchema) == 0 {
			ti.ResponseSchema = b.ResponseAlt
		}
		if ti.Description == "" {
			out[i].Error = "task() needs {description, subagentType}"
			continue
		}
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			defer func() {
				if r := recover(); r != nil {
					if !durable.IsPause(r) {
						panic(r)
					}
					pauses[i] = r
				}
			}()
			r, err := in.task(ctx, calls[i], ti)
			switch {
			case err != nil:
				out[i].Error = "task: " + err.Error()
			case r.IsError:
				out[i].Error = "task: " + schema.Text(r.Content)
			default:
				out[i] = taskOutcome{Value: schema.Text(r.Content), JSON: len(ti.ResponseSchema) > 0}
			}
		})
	}
	wg.Wait()
	for _, p := range pauses {
		if p != nil {
			return "", jsrt.Stop(interp.Pause{Value: p}) // a sub-agent waits for a person: the eval call pauses
		}
	}
	raw, err := json.Marshal(out)
	return string(raw), err
}
