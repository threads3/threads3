package deep

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/fastschema/qjs"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/tool"
)

// InterpreterConfig configures WithInterpreter.
type InterpreterConfig struct {
	// Tools callable from code as tools.<camelName>(args): names, or "*"
	// for every read-only tool of the agent. Tools that are not read-only
	// must be named explicitly. Calls from code go through the agent's
	// wrap_tool_call chain (agentkit.CallTool): a tool under human approval
	// pauses the evaluation, which runs again once answered (finished
	// calls answer from the journal, never twice).
	Tools []string
	// Timeout per evaluation (default 20s), MemoryMB (default 64),
	// MaxCalls tool calls per evaluation (default 100).
	Timeout  time.Duration
	MemoryMB int
	MaxCalls int
}

// NameInterpreter names the interpreter middleware.
const NameInterpreter = "interpreter"

// interpState persists `state` across evaluations of a thread.
var interpState = kernel.NewChannel[json.RawMessage]("interpreter_state")

type interpreter struct {
	cfg   InterpreterConfig
	tools map[string]tool.Tool // bridged, by name
	subs  *subAgents           // task() targets (nil = none)
}

const interpMaxOut = 64 << 10

func (in *interpreter) Name() string                  { return NameInterpreter }
func (in *interpreter) Channels() []kernel.ChannelDef { return []kernel.ChannelDef{interpState} }

func (in *interpreter) SystemPrompt(kernel.State) string {
	var names []string
	for _, n := range slices.Sorted(mapsKeys(in.tools)) {
		names = append(names, "tools."+camel(n))
	}
	p := "## Code\nUse `eval` to run JavaScript (the body of an async function; `return` a JSON-serializable result, console.log is captured) for loops, batching and data transformation. Intermediate values stay out of your context — return only what you need. `state` is an object kept across eval calls of this conversation. No filesystem or network."
	if len(names) > 0 {
		p += " Callable tools (await them, they take one argument object and return text): " + strings.Join(names, ", ") + "."
	}
	if in.subs != nil {
		p += " `await task({description, subagent_type})` runs a sub-agent and returns its report; `Promise.all` runs several at once."
	}
	return p
}

func mapsKeys[V any](m map[string]V) func(func(string) bool) {
	return func(yield func(string) bool) {
		for k := range m {
			if !yield(k) {
				return
			}
		}
	}
}

// camel turns snake_case into camelCase (web_search → webSearch).
func camel(s string) string {
	parts := strings.FieldsFunc(s, func(r rune) bool { return r == '_' || r == '-' || r == '.' })
	for i := 1; i < len(parts); i++ {
		r := []rune(parts[i])
		r[0] = unicode.ToUpper(r[0])
		parts[i] = string(r)
	}
	return strings.Join(parts, "")
}

func (in *interpreter) Tools() []tool.Tool {
	type evalIn struct {
		Code string `json:"code" desc:"JavaScript: the body of an async function"`
	}
	effect := tool.EffectReadOnly
	for _, t := range in.tools {
		if t.Spec().Effect != tool.EffectReadOnly {
			effect = tool.EffectExternalWrite
		}
	}
	return []tool.Tool{tool.Typed(tool.Spec{Name: "eval", Version: "1", Effect: effect, Idempotent: effect == tool.EffectReadOnly,
		Description: "Run JavaScript in a sandboxed interpreter (no filesystem or network); returns console output and the returned value."},
		func(ctx context.Context, c tool.Call, a evalIn) (tool.Result, error) {
			out, err := in.eval(ctx, c, a.Code)
			if kernel.IsInterrupt(err) {
				return tool.Result{}, err // a nested call waits for approval: the eval call pauses
			}
			if err != nil {
				return tool.TextResult(out+err.Error(), true), nil
			}
			return tool.TextResult(out, false), nil
		})}
}

type capWriter struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (w *capWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.buf.Len() < interpMaxOut {
		w.buf.Write(p)
	}
	return len(p), nil
}

func (in *interpreter) eval(ctx context.Context, c tool.Call, code string) (out string, err error) {
	var pause error // a nested call's approval interrupt
	defer func() {
		if p := recover(); p != nil {
			out, err = "", errors.New("error: the evaluation was stopped (time or memory limit)")
		}
		if pause != nil {
			out, err = "", pause
		}
	}()
	scratch, err := os.MkdirTemp("", "deep-eval-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(scratch)
	rctx, kill := context.WithCancel(context.Background())
	defer kill()
	logs := &capWriter{}
	rt, err := qjs.New(qjs.Option{CWD: scratch, Context: rctx, CloseOnContextDone: true,
		MemoryLimit: in.cfg.MemoryMB << 20, MaxStackSize: 1 << 20, Stdout: logs, Stderr: logs})
	if err != nil {
		return "", fmt.Errorf("interpreter unavailable: %w", err)
	}
	defer func() {
		defer func() { _ = recover() }()
		rt.Close()
	}()
	ectx, cancel := context.WithTimeout(ctx, in.cfg.Timeout)
	defer cancel()
	go func() { <-ectx.Done(); kill() }()
	jc := rt.Context()
	calls, tasks := 0, 0
	var mu sync.Mutex
	jc.SetAsyncFunc("__deep_call", func(this *qjs.This) {
		args := this.Args()
		reject := func(e error) { this.Promise().Reject(this.Context().NewError(e)) }
		if len(args) < 2 {
			reject(errors.New("bad call"))
			return
		}
		name, input := args[0].String(), json.RawMessage(args[1].String())
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		if n > in.cfg.MaxCalls {
			reject(fmt.Errorf("too many tool calls (max %d)", in.cfg.MaxCalls))
			return
		}
		t := in.tools[name]
		if err := tool.Validate(t.Spec(), input); err != nil {
			reject(fmt.Errorf("%s: invalid arguments: %v", name, err))
			return
		}
		// through the agent's wrap_tool_call chain (limits, guards,
		// approvals), journaled: a re-run after an approval answers the
		// finished calls from the journal
		res, err := agentkit.CallTool(ectx, name, input)
		if errors.Is(err, agentkit.ErrOutsideTool) {
			sub := c
			sub.CallID, sub.Input = fmt.Sprintf("%s-j%d", c.CallID, n), input
			sub.IdempotencyKey = c.IdempotencyKey + "/" + sub.CallID
			res, err = t.Execute(ectx, sub)
		}
		if kernel.IsInterrupt(err) {
			mu.Lock()
			pause = err
			mu.Unlock()
			kill()
			reject(errors.New("waiting for approval"))
			return
		}
		switch {
		case err != nil:
			reject(fmt.Errorf("%s: %v", name, err))
		case res.IsError:
			reject(fmt.Errorf("%s: %s", name, resultText(res)))
		default:
			this.Promise().Resolve(this.Context().NewString(resultText(res)))
		}
	})
	jc.SetAsyncFunc("__deep_task", func(this *qjs.This) {
		args := this.Args()
		if in.subs == nil || len(args) < 1 {
			this.Promise().Reject(this.Context().NewError(errors.New("task() is not available")))
			return
		}
		var a taskIn
		if err := json.Unmarshal([]byte(args[0].String()), &a); err != nil || a.Description == "" {
			this.Promise().Reject(this.Context().NewError(errors.New("task() needs {description, subagent_type}")))
			return
		}
		if a.SubagentType == "" {
			a.SubagentType = GeneralPurpose
		}
		mu.Lock()
		tasks++
		n := tasks
		mu.Unlock()
		// each task() call has its own child thread, continued on a re-run
		sub := c
		sub.CallID = fmt.Sprintf("%s-t%d", c.CallID, n)
		res, err := in.subs.run(ectx, sub, a)
		switch {
		case err != nil:
			this.Promise().Reject(this.Context().NewError(err))
		case res.IsError:
			this.Promise().Reject(this.Context().NewError(errors.New(resultText(res))))
		default:
			this.Promise().Resolve(this.Context().NewString(resultText(res)))
		}
	})
	saved := json.RawMessage("{}")
	if st, ok := agentkit.ToolState(ctx); ok {
		if v, ok := interpState.Lookup(st); ok && len(v) > 0 {
			saved = v
		}
	}
	var prelude strings.Builder
	fmt.Fprintf(&prelude, "delete globalThis.std; delete globalThis.os; globalThis.tools = {};\nglobalThis.state = %s;\n", saved)
	for _, n := range slices.Sorted(mapsKeys(in.tools)) {
		fmt.Fprintf(&prelude, "tools[%q] = (a) => __deep_call(%q, JSON.stringify(a === undefined ? {} : a));\n", camel(n), n)
	}
	prelude.WriteString("Object.freeze(globalThis.tools);\nglobalThis.task = (a) => __deep_task(JSON.stringify(typeof a === 'string' ? {description: a} : a));\n")
	if v, err := jc.Eval("prelude.js", qjs.Code(prelude.String())); err != nil {
		return "", fmt.Errorf("interpreter setup: %w", err)
	} else {
		v.Free()
	}
	val, err := jc.Eval("main.js", qjs.Code("(async () => {\n"+code+"\n})().then((r) => r === undefined ? undefined : JSON.stringify(r))"))
	if err == nil && val.IsPromise() {
		val, err = val.Await()
	}
	prefix := ""
	if l := strings.TrimRight(logs.buf.String(), "\n"); l != "" {
		prefix = "console:\n" + l + "\n\n"
	}
	if pause != nil {
		return "", pause
	}
	if ectx.Err() != nil {
		panic("limit")
	}
	if err != nil {
		return prefix, fmt.Errorf("error: %v", err)
	}
	defer val.Free()
	result := "(no return value)"
	if !val.IsUndefined() {
		result = val.String()
	}
	if len(result) > interpMaxOut {
		result = result[:interpMaxOut] + "…(truncated)"
	}
	if sv, err := jc.Eval("state.js", qjs.Code(`JSON.stringify(globalThis.state === undefined ? null : globalThis.state)`)); err == nil {
		if now := sv.String(); now != string(saved) && len(now) <= interpMaxOut {
			agentkit.ToolWrites(ctx, interpState.Set(json.RawMessage(now)))
		}
		sv.Free()
	}
	return prefix + "result:\n" + result, nil
}

func resultText(r tool.Result) string {
	var b strings.Builder
	for _, bl := range r.Content {
		b.WriteString(bl.Text)
	}
	return b.String()
}

// newInterpreter resolves the bridged tools.
func newInterpreter(cfg InterpreterConfig, agentTools []tool.Tool, approval func(string) bool, subs *subAgents) *interpreter {
	if cfg.Timeout <= 0 {
		cfg.Timeout = 20 * time.Second
	}
	if cfg.MemoryMB <= 0 {
		cfg.MemoryMB = 64
	}
	if cfg.MaxCalls <= 0 {
		cfg.MaxCalls = 100
	}
	in := &interpreter{cfg: cfg, tools: map[string]tool.Tool{}, subs: subs}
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
