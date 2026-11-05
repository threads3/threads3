package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/fastschema/qjs"

	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/sandbox"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// InterpreterConfig enables the js_eval tool (design 21 T2, compare Deep
// Agents "interpreters" + programmatic tool calling): the agent writes
// JavaScript run in QuickJS compiled to WebAssembly (fastschema/qjs on
// wazero) — no host filesystem (an empty scratch directory is the only
// mount, size-capped), no network, no shell — and may call allow-listed
// tools as `await tools.name(args)`.
//
// Unlike Deep Agents (whose bridged calls skip approvals), every bridged
// call is checked here like a direct one: the tool must be in the run's
// definition and in Tools, and the run's policy decides. Read-only calls
// the policy allows run inline; any other call becomes a nested call
// record (turn -1, id <js_eval call>-j<n>) that goes through the normal
// pipeline — hooks, policy, approval, execution, recovery. When it needs
// approval the evaluation stops and js_eval waits for the decision
// (awaiting_approval); the decision re-runs the script, earlier nested
// calls answer from their records (never executed twice) and the approved
// one executes. Each bridged call is recorded as a tool.nested event.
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

// EventToolNested records one tool call made from js_eval code.
const EventToolNested = "tool.nested"

// EventToolSuspended marks a js_eval call parked on a nested approval
// {call_id, nested_call_id}.
const EventToolSuspended = "tool.suspended"

const (
	interpName       = "js_eval"
	interpMaxCode    = 64 << 10
	interpMaxOut     = 64 << 10
	interpMaxScratch = 8 << 20
	// nestedTurn marks call records made from js_eval code: they never
	// join a turn's batch (no tool_use block of their own).
	nestedTurn = -1
)

// interpSuspended flags js_eval attempts (callID#attempt) that parked on
// a nested approval instead of finishing.
var interpSuspended sync.Map

// errInterpSuspend stops an evaluation that waits for an approval.
var errInterpSuspend = errors.New("js_eval suspended for approval")

func (e *Engine) interpTool() tool.Tool {
	ic := *e.cfg.Interpreter
	if ic.MemoryMB <= 0 {
		ic.MemoryMB = 64
	}
	if ic.Timeout <= 0 {
		ic.Timeout = 20 * time.Second
	}
	if ic.MaxWall <= 0 {
		ic.MaxWall = 30 * time.Minute
	}
	if ic.MaxCalls <= 0 {
		ic.MaxCalls = 100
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
			names[i] = "tools." + camel(n)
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
		out, err := ev.run(ctx, in.Code)
		if errors.Is(err, errInterpSuspend) {
			interpSuspended.Store(c.CallID+"#"+strings.TrimPrefix(c.AttemptID, c.CallID+"/"), true)
			return tool.TextResult("waiting for approval", false), nil
		}
		res := tool.TextResult(out, false)
		if err != nil {
			res = tool.TextResult(out+err.Error(), true)
		}
		if ev.usage.Known || ev.usage.InputTokens+ev.usage.OutputTokens > 0 {
			u := ev.usage
			res.Usage = &u
		}
		return res, nil
	})
}

func camel(name string) string {
	var b strings.Builder
	up := false
	for i, r := range name {
		switch {
		case r == '_' || r == '-' || r == '.':
			up = i > 0
		case up:
			b.WriteRune(unicode.ToUpper(r))
			up = false
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

// capWriter keeps at most max bytes.
type capWriter struct {
	mu  sync.Mutex
	buf bytes.Buffer
	max int
}

func (w *capWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if room := w.max - w.buf.Len(); room > 0 {
		if len(p) > room {
			w.buf.Write(p[:room])
		} else {
			w.buf.Write(p)
		}
	}
	return len(p), nil
}

// evalClock is the script-time budget: paused while the host works (tool
// calls, sub-agents), fire runs once it is spent.
type evalClock struct {
	mu     sync.Mutex
	left   time.Duration
	since  time.Time
	paused int
	t      *time.Timer
	fire   func()
}

func startClock(d time.Duration, fire func()) *evalClock {
	return &evalClock{left: d, since: time.Now(), fire: fire, t: time.AfterFunc(d, fire)}
}

func (k *evalClock) pause() {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.paused == 0 {
		k.t.Stop()
		k.left -= time.Since(k.since)
	}
	k.paused++
}

func (k *evalClock) resume() {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.paused--; k.paused == 0 {
		k.since = time.Now()
		k.t = time.AfterFunc(max(k.left, 0), k.fire)
	}
}

func (k *evalClock) stop() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.t.Stop()
	k.paused = 1 << 30
}

// jsEval is one js_eval evaluation.
type jsEval struct {
	e         *Engine
	c         tool.Call
	ic        InterpreterConfig
	clock     *evalClock
	calls     int
	journaled int // nested call records addressed (ids -j1, -j2, …)
	tasks     int
	children  []string
	suspended atomic.Bool
	usage     schema.Usage
}

func (ev *jsEval) run(ctx context.Context, code string) (out string, err error) {
	ic := ev.ic
	// a module killed by the limits makes later qjs calls panic: report
	// that as the limit, never as a crash of the tool
	defer func() {
		if r := recover(); r != nil {
			out, err = "", fmt.Errorf("stopped: time limit (%s), memory or scratch size exceeded", ic.Timeout)
		}
		if ev.suspended.Load() {
			out, err = "", errInterpSuspend
		} else if err != nil {
			ev.cancelChildren()
		}
	}()
	scratch, err := os.MkdirTemp("", "t3js-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(scratch)
	// the interpreter gets its own context: creating it may compile the
	// WASM module once (slow); the evaluation budget starts after that
	rctx, kill := context.WithCancel(context.Background())
	defer kill()
	stdout := &capWriter{max: interpMaxOut}
	rt, err := qjs.New(qjs.Option{CWD: scratch, Context: rctx, CloseOnContextDone: true,
		MemoryLimit: ic.MemoryMB << 20, MaxStackSize: 1 << 20, Stdout: stdout, Stderr: stdout})
	if err != nil {
		return "", fmt.Errorf("interpreter unavailable: %w", err)
	}
	defer func() {
		defer func() { _ = recover() }() // freeing a module killed by the limits fails
		rt.Close()
	}()
	ctx, cancel := context.WithTimeout(ctx, ic.MaxWall)
	defer cancel()
	ev.clock = startClock(ic.Timeout, cancel)
	defer ev.clock.stop()
	limited := make(chan struct{})
	go func() {
		<-ctx.Done()
		close(limited)
		kill() // stops the WASM module (CloseOnContextDone)
	}()
	// the scratch mount is the interpreter's only filesystem: cap its size
	go func() {
		t := time.NewTicker(100 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				var n int64
				_ = filepath.WalkDir(scratch, func(_ string, d fs.DirEntry, err error) error {
					if err == nil && !d.IsDir() {
						if fi, err := d.Info(); err == nil {
							n += fi.Size()
						}
					}
					return nil
				})
				if n > interpMaxScratch {
					cancel()
					return
				}
			}
		}
	}()
	jc := rt.Context()
	suspend := func() {
		ev.suspended.Store(true)
		cancel()
	}

	jc.SetAsyncFunc("__t3_call", func(this *qjs.This) {
		args := this.Args()
		reject := func(msg string) { this.Promise().Reject(this.Context().NewError(fmt.Errorf("%s", msg))) }
		if len(args) < 2 {
			reject("bad call")
			return
		}
		name, input := args[0].String(), args[1].String()
		if ev.calls++; ev.calls > ic.MaxCalls {
			reject(fmt.Sprintf("too many tool calls (max %d)", ic.MaxCalls))
			return
		}
		ev.clock.pause()
		res, err := ev.bridgedCall(ctx, name, json.RawMessage(input))
		ev.clock.resume()
		switch {
		case errors.Is(err, errInterpSuspend):
			suspend()
		case err != nil:
			reject(err.Error())
		default:
			this.Promise().Resolve(this.Context().NewString(res))
		}
	})
	jc.SetFunc("__t3_spawn", func(this *qjs.This) (*qjs.Value, error) {
		args := this.Args()
		if len(args) < 1 {
			return nil, fmt.Errorf("bad task call")
		}
		id, err := ev.spawn(args[0].String())
		if err != nil {
			return nil, err
		}
		return this.Context().NewString(id), nil
	})
	jc.SetAsyncFunc("__t3_wait", func(this *qjs.This) {
		args := this.Args()
		if len(args) < 1 {
			this.Promise().Reject(this.Context().NewError(fmt.Errorf("bad wait")))
			return
		}
		ev.clock.pause()
		r := ev.e.awaitTask(ctx, ev.c, args[0].String())
		ev.clock.resume()
		if r.Usage != nil {
			addUsage(&ev.usage, *r.Usage)
		}
		if r.IsError {
			this.Promise().Reject(this.Context().NewError(fmt.Errorf("%s", contentText(r.Content))))
			return
		}
		this.Promise().Resolve(this.Context().NewString(contentText(r.Content)))
	})
	var saved json.RawMessage
	if ev.c.State == nil || !ev.c.State.Get(interpName, "state", &saved) || len(saved) == 0 {
		saved = json.RawMessage("{}")
	}
	jc.SetFunc("__t3_state", func(this *qjs.This) (*qjs.Value, error) {
		return this.Context().NewString(string(saved)), nil
	})
	names := ev.toolNames(ctx)
	var prelude strings.Builder
	prelude.WriteString("delete globalThis.std; delete globalThis.os; globalThis.tools = {};\n")
	for _, n := range names {
		fmt.Fprintf(&prelude, "tools[%q] = (a) => __t3_call(%q, JSON.stringify(a === undefined ? {} : a));\n", camel(n), n)
	}
	prelude.WriteString(`Object.freeze(globalThis.tools);
globalThis.state = JSON.parse(__t3_state());
globalThis.task = (a) => {
  if (typeof a === "string") a = { prompt: a };
  a = Object.assign({ description: "sub-agent task from js_eval code" }, a);
  const id = __t3_spawn(JSON.stringify(a));
  const parse = !!a.response_schema;
  let p;
  return { then(ok, fail) { p = p || __t3_wait(id).then((r) => parse ? JSON.parse(r) : r); return p.then(ok, fail); } };
};
`)
	if v, err := jc.Eval("prelude.js", qjs.Code(prelude.String())); err != nil {
		return "", fmt.Errorf("interpreter setup: %w", err)
	} else {
		v.Free()
	}
	val, err := jc.Eval("main.js", qjs.Code("(async () => {\n"+code+"\n})().then((r) => r === undefined ? undefined : JSON.stringify(r))"))
	if err == nil && val.IsPromise() {
		val, err = val.Await()
	}
	logs := strings.TrimRight(stdout.buf.String(), "\n")
	prefix := ""
	if logs != "" {
		prefix = "console:\n" + logs + "\n\n"
	}
	if ctx.Err() != nil {
		panic("limit") // the module is gone: no Free calls (recovered above)
	}
	if err != nil {
		return prefix, fmt.Errorf("error: %v", err)
	}
	defer val.Free()
	result := ""
	if !val.IsUndefined() {
		result = val.String()
	}
	if len(result) > interpMaxOut {
		result = result[:interpMaxOut] + "…(truncated)"
	}
	if result == "" {
		result = "(no return value)"
	}
	if ev.c.State != nil {
		sv, serr := jc.Eval("state.js", qjs.Code(`JSON.stringify(globalThis.state === undefined ? null : globalThis.state)`))
		if serr != nil {
			return prefix, fmt.Errorf("state not saved: %v", serr)
		}
		now := sv.String()
		sv.Free()
		if now != string(saved) {
			if err := ev.c.State.Set(interpName, "state", json.RawMessage(now)); err != nil {
				return prefix, fmt.Errorf("state not saved: %v", err)
			}
		}
	}
	return prefix + "result:\n" + result, nil
}

// toolNames lists the tools exposed as tools.<camel> (task is task()).
func (ev *jsEval) toolNames(ctx context.Context) []string {
	names := ev.ic.Tools
	if slices.Contains(names, "*") {
		def, err := ev.e.runDefinition(ev.c.Scope, ev.c.RunID)
		if err != nil {
			return nil
		}
		names = def.Tools
	}
	return slices.DeleteFunc(slices.Clone(names), func(n string) bool {
		return n == interpName || n == "task" || n == "task_output" || n == "*"
	})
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
	if ev.tasks++; ev.tasks > ev.ic.MaxTasks {
		return "", fmt.Errorf("too many sub-agents (max %d per js_eval call)", ev.ic.MaxTasks)
	}
	var a taskArgs
	if err := json.Unmarshal([]byte(input), &a); err != nil {
		return "", fmt.Errorf("bad task arguments: %v", err)
	}
	a.RunInBackground = false
	ref, bad := ev.e.spawnTask(ev.c, a, fmt.Sprintf("%s-t%d", ev.c.CallID, ev.tasks))
	if bad != nil {
		return "", fmt.Errorf("%s", contentText(bad.Content))
	}
	ev.children = append(ev.children, ref.RunID)
	return ref.RunID, nil
}

// cancelChildren stops the sub-agents of a failed evaluation (a suspended
// one keeps them: the re-run attaches to them again).
func (ev *jsEval) cancelChildren() {
	for _, id := range ev.children {
		_ = ev.e.Cancel(WithScope(context.Background(), ev.c.Scope), id)
	}
}

func addUsage(dst *schema.Usage, u schema.Usage) {
	dst.InputTokens += u.InputTokens
	dst.OutputTokens += u.OutputTokens
	dst.CacheReadTokens += u.CacheReadTokens
	dst.CacheWriteTokens += u.CacheWriteTokens
	dst.ReasoningTokens += u.ReasoningTokens
	dst.Known = u.Known
}

// bridgedCall runs one tool called from interpreter code, checked like a
// direct call: allow-listed and in the run's definition; read-only calls
// the policy allows run inline, everything else through a nested call
// record (nestedCall). Recorded as a tool.nested event.
func (ev *jsEval) bridgedCall(ctx context.Context, name string, input json.RawMessage) (string, error) {
	e, parent, ic := ev.e, ev.c, ev.ic
	start := time.Now()
	record := func(nestedID, errText string) {
		if parent.Emit != nil {
			d := map[string]any{"parent_call_id": parent.CallID, "name": name,
				"input": json.RawMessage(clipJSON(input)), "ms": time.Since(start).Milliseconds(), "error": errText}
			if nestedID != "" {
				d["call_id"] = nestedID
			}
			parent.Emit(EventToolNested, d)
		}
	}
	refuse := func(msg string) (string, error) { record("", msg); return "", fmt.Errorf("%s", msg) }
	if name == interpName || name == "task" || name == "task_output" || !slices.Contains(ic.Tools, name) && !slices.Contains(ic.Tools, "*") {
		return refuse(name + " is not callable from js_eval")
	}
	var run store.RunRecord
	if err := e.readTx(ctx, func(tx store.Tx) error {
		var err error
		run, err = tx.Runs().Get(ctx, parent.Scope, parent.RunID)
		return err
	}); err != nil {
		return refuse("run unavailable")
	}
	if !slices.Contains(run.Definition.Tools, name) {
		return refuse(name + " is not one of this agent's tools")
	}
	t, ok := e.toolFor(run.Definition, name)
	if !ok {
		return refuse("unknown tool " + name)
	}
	spec := t.Spec()
	if err := tool.Validate(spec, input); err != nil {
		return refuse("invalid arguments for " + name + ": " + err.Error())
	}
	sandboxed := run.Definition.Sandbox != "" && run.Definition.Sandbox != sandbox.ModeNone
	if spec.Effect != tool.EffectReadOnly || policy.Evaluate(run.Definition.Policy, spec, input, policy.Env{Sandboxed: sandboxed}) != policy.DecisionAllow {
		ev.journaled++
		nid := fmt.Sprintf("%s-j%d", parent.CallID, ev.journaled)
		text, err := ev.nestedCall(ctx, run, nid, name, input)
		switch {
		case errors.Is(err, errInterpSuspend):
			record(nid, "waiting for approval")
		case err != nil:
			record(nid, err.Error())
		default:
			record(nid, "")
		}
		return text, err
	}
	call := parent
	call.Input = input
	call.CallID = parent.CallID + "/" + name
	call.Custom, call.Emit, call.Progress = nil, nil, nil
	res, err := t.Execute(ctx, call)
	if err != nil {
		return refuse(err.Error())
	}
	text := contentText(res.Content)
	if res.IsError {
		return refuse(text)
	}
	if len(text) > interpMaxOut {
		text = text[:interpMaxOut]
	}
	record("", "")
	return text, nil
}

// nestedCall drives a bridged call through a call record of its own:
// proposed (hooks + policy; ask parks the js_eval call in the same
// transaction), then executed by executeOne; a re-run finds the record
// and answers from it.
func (ev *jsEval) nestedCall(ctx context.Context, run store.RunRecord, nid, name string, input json.RawMessage) (string, error) {
	e, parent := ev.e, ev.c
	var rec store.CallRecord
	found := false
	if err := e.readTx(ctx, func(tx store.Tx) error {
		c, err := tx.Calls().Get(ctx, parent.Scope, nid)
		if err == nil {
			rec, found = c, true
		} else if schema.CodeOf(err) != schema.CodeNotFound {
			return err
		}
		return nil
	}); err != nil {
		return "", err
	}
	if !found {
		var hk hooks.PreOutcome
		if hr := e.hooksFor(run.Definition); hr != nil {
			hk = hr.Pre(ctx, name, input, run.ID, run.TaskID, parent.Workdir)
		}
		var parked bool
		err := e.transactRetry(ctx, func() { parked = false }, func(tx store.Tx) error {
			r, err := tx.Runs().Get(ctx, parent.Scope, parent.RunID)
			if err != nil {
				return err
			}
			for _, tr := range hk.Traces {
				tr.CallID = nid
				evType := schema.EventHookRan
				if tr.Err != "" {
					evType = schema.EventHookError
				}
				e.appendEventTx(tx, &schema.Event{Scope: r.Scope, TaskID: r.TaskID, RunID: r.ID, Type: evType, Data: eventData(tr)})
			}
			c, ask, err := e.proposeCallTx(ctx, tx, &r, nid, name, input, nestedTurn, ev.journaled, hk)
			if err != nil {
				return err
			}
			rec = c
			if ask {
				parked = true
				return e.parkInterpTx(ctx, tx, r, nid)
			}
			return nil
		})
		if err != nil {
			return "", err
		}
		e.publishRunEvents(parent.Scope, parent.RunID)
		if parked {
			return "", errInterpSuspend
		}
	} else if rec.Name != name || (rec.ArgsHash != hashJSON(input) && rec.Note != noteEditedByReviewer) {
		return "", fmt.Errorf("the script made a different tool call than in its earlier attempt (%s): keep js_eval code deterministic", nid)
	}
	switch rec.Status {
	case store.CallAwaitingApproval:
		if err := e.transact(ctx, func(tx store.Tx) error {
			r, err := tx.Runs().Get(ctx, parent.Scope, parent.RunID)
			if err != nil {
				return err
			}
			return e.parkInterpTx(ctx, tx, r, nid)
		}); err != nil {
			return "", err
		}
		return "", errInterpSuspend
	case store.CallPrepared:
		if err := e.executeOne(ctx, parent.Scope, parent.RunID, rec); err != nil {
			return "", err
		}
		if err := e.readTx(ctx, func(tx store.Tx) error {
			var err error
			rec, err = tx.Calls().Get(ctx, parent.Scope, nid)
			return err
		}); err != nil {
			return "", err
		}
	}
	text := ""
	if rec.Result != nil {
		text = contentText(rec.Result.Content)
	}
	switch rec.Status {
	case store.CallSucceeded:
		if len(text) > interpMaxOut {
			text = text[:interpMaxOut]
		}
		return text, nil
	case store.CallDispatching, store.CallUnknown, store.CallPrepared:
		return "", fmt.Errorf("%s (%s): outcome unknown", name, nid)
	}
	if text == "" {
		text = name + " " + rec.Status
	}
	return "", fmt.Errorf("%s", text)
}

// parkInterpTx moves the dispatching js_eval call to awaiting_approval
// (inside the transaction that made its nested approval pending, so a
// decision always finds it parked).
func (e *Engine) parkInterpTx(ctx context.Context, tx store.Tx, run store.RunRecord, nid string) error {
	pid := nestedParent(nid)
	c, err := tx.Calls().Get(ctx, run.Scope, pid)
	if err != nil {
		return err
	}
	if c.Status != store.CallDispatching {
		return nil
	}
	c.Status = store.CallAwaitingApproval
	c.UpdatedAt = e.now()
	if err := tx.Calls().Update(ctx, &c); err != nil {
		return err
	}
	e.appendEventTx(tx, &schema.Event{Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID, Type: EventToolSuspended,
		Data: eventData(map[string]string{"call_id": pid, "nested_call_id": nid})})
	return nil
}

// resumeSuspendedTx re-prepares a parked js_eval call once none of its
// nested approvals is pending (settleApprovalTx, any verdict).
func (e *Engine) resumeSuspendedTx(ctx context.Context, tx store.Tx, nested store.CallRecord) error {
	pid := nestedParent(nested.CallID)
	c, err := tx.Calls().Get(ctx, nested.Scope, pid)
	if err != nil || c.Status != store.CallAwaitingApproval {
		return err
	}
	pending, err := tx.Approvals().PendingForRun(ctx, nested.Scope, nested.RunID)
	if err != nil {
		return err
	}
	for _, ap := range pending {
		if ap.CallID == pid || strings.HasPrefix(ap.CallID, pid+"-j") {
			return nil
		}
	}
	c.Status = store.CallPrepared
	c.UpdatedAt = e.now()
	return tx.Calls().Update(ctx, &c)
}

// nestedParent is the js_eval call id of a nested call id (<id>-j<n>).
func nestedParent(nid string) string {
	if i := strings.LastIndex(nid, "-j"); i > 0 {
		return nid[:i]
	}
	return nid
}

func clipJSON(b json.RawMessage) []byte {
	if len(b) <= 4096 {
		return b
	}
	q, _ := json.Marshal(string(b[:4096]) + "…")
	return q
}

func contentText(bs []schema.Block) string {
	var b strings.Builder
	for _, x := range bs {
		if x.Type == schema.BlockText {
			b.WriteString(x.Text)
		}
	}
	return b.String()
}
