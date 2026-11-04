package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/fastschema/qjs"

	"github.com/threads3/framework/policy"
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
// definition and in Tools, read-only, and allowed by the run's policy
// without asking; anything else is refused with a hint to call the tool
// directly. Each bridged call is recorded as a tool.nested event.
type InterpreterConfig struct {
	// Tools is the programmatic-tool-calling allowlist (none: pure JS;
	// "*": every read-only tool of the run's definition).
	Tools []string
	// MemoryMB caps the QuickJS heap (default 64).
	MemoryMB int
	// Timeout bounds one evaluation (default 20s).
	Timeout time.Duration
	// MaxCalls bounds the bridged tool calls of one evaluation (default 100).
	MaxCalls int
}

// EventToolNested records one tool call made from js_eval code.
const EventToolNested = "tool.nested"

const (
	interpMaxCode    = 64 << 10
	interpMaxOut     = 64 << 10
	interpMaxScratch = 8 << 20
)

func (e *Engine) interpTool() tool.Tool {
	ic := *e.cfg.Interpreter
	if ic.MemoryMB <= 0 {
		ic.MemoryMB = 64
	}
	if ic.Timeout <= 0 {
		ic.Timeout = 20 * time.Second
	}
	if ic.MaxCalls <= 0 {
		ic.MaxCalls = 100
	}
	desc := "Run JavaScript (ES2023) in an isolated interpreter: no files, network or shell. The code is the body of an async function — use `return` for the result (returned as JSON) and `await`. console.log output is returned too. Use it to loop, branch, filter and aggregate without sending intermediate data back to you."
	if slices.Contains(ic.Tools, "*") {
		desc += " Your read-only tools are callable as async functions: `await tools.<camelCaseName>({...args})` (e.g. web_search → tools.webSearch), resolving to the tool's text result. Tools that change things or need approval cannot be called here — call them directly."
	} else if len(ic.Tools) > 0 {
		var names []string
		for _, n := range ic.Tools {
			names = append(names, "tools."+camel(n))
		}
		desc += " Callable tools (async, one object argument following the tool's schema, resolving to the tool's text result): " + strings.Join(names, ", ") + ". Tools that change things or need approval cannot be called here — call them directly."
	}
	spec := tool.Spec{Name: "js_eval", Version: "1", Effect: tool.EffectReadOnly, Idempotent: true, Description: desc,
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
		out, err := e.runJS(ctx, c, ic, in.Code)
		if err != nil {
			return tool.TextResult(out+err.Error(), true), nil
		}
		return tool.TextResult(out, false), nil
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

func (e *Engine) runJS(ctx context.Context, c tool.Call, ic InterpreterConfig, code string) (out string, err error) {
	// a module killed by the limits makes later qjs calls panic: report
	// that as the limit, never as a crash of the tool
	defer func() {
		if r := recover(); r != nil {
			out, err = "", fmt.Errorf("stopped: time limit (%s), memory or scratch size exceeded", ic.Timeout)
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
	ctx, cancel := context.WithTimeout(ctx, ic.Timeout)
	defer cancel()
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

	calls := 0
	jc.SetAsyncFunc("__t3_call", func(this *qjs.This) {
		args := this.Args()
		reject := func(msg string) { this.Promise().Reject(this.Context().NewError(fmt.Errorf("%s", msg))) }
		if len(args) < 2 {
			reject("bad call")
			return
		}
		name, input := args[0].String(), args[1].String()
		if calls++; calls > ic.MaxCalls {
			reject(fmt.Sprintf("too many tool calls (max %d)", ic.MaxCalls))
			return
		}
		res, err := e.bridgedCall(ctx, c, ic, name, json.RawMessage(input))
		if err != nil {
			reject(err.Error())
			return
		}
		this.Promise().Resolve(this.Context().NewString(res))
	})
	names := ic.Tools
	if slices.Contains(ic.Tools, "*") {
		names = e.readOnlyToolsOf(ctx, c)
	}
	var prelude strings.Builder
	prelude.WriteString("delete globalThis.std; delete globalThis.os; globalThis.tools = {};\n")
	for _, n := range names {
		fmt.Fprintf(&prelude, "tools[%q] = (a) => __t3_call(%q, JSON.stringify(a === undefined ? {} : a));\n", camel(n), n)
	}
	prelude.WriteString("Object.freeze(globalThis.tools);\n")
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
	return prefix + "result:\n" + result, nil
}

// bridgedCall runs one tool called from interpreter code, checked like a
// direct call: allow-listed, in the run's definition, read-only, allowed
// by policy without asking; recorded as a tool.nested event.
func (e *Engine) bridgedCall(ctx context.Context, parent tool.Call, ic InterpreterConfig, name string, input json.RawMessage) (string, error) {
	start := time.Now()
	record := func(errText string) {
		if parent.Emit != nil {
			parent.Emit(EventToolNested, map[string]any{"parent_call_id": parent.CallID, "name": name,
				"input": json.RawMessage(clipJSON(input)), "ms": time.Since(start).Milliseconds(), "error": errText})
		}
	}
	refuse := func(msg string) (string, error) { record(msg); return "", fmt.Errorf("%s", msg) }
	if name == "js_eval" || !slices.Contains(ic.Tools, name) && !slices.Contains(ic.Tools, "*") {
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
	t, ok := e.tools.Get(name)
	if !ok {
		return refuse("unknown tool " + name)
	}
	spec := t.Spec()
	if spec.Effect != tool.EffectReadOnly {
		return refuse(name + " changes things: call it directly (not from js_eval)")
	}
	if err := tool.Validate(spec, input); err != nil {
		return refuse("invalid arguments for " + name + ": " + err.Error())
	}
	if dec := policy.Evaluate(run.Definition.Policy, spec, input, policy.Env{Sandboxed: parent.Sandbox != nil}); dec != policy.DecisionAllow {
		return refuse(name + " needs approval or is denied by policy: call it directly")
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
	record("")
	return text, nil
}

// readOnlyToolsOf lists the read-only tools of the call's run definition
// (the "*" allowlist).
func (e *Engine) readOnlyToolsOf(ctx context.Context, c tool.Call) []string {
	var run store.RunRecord
	if e.readTx(ctx, func(tx store.Tx) error {
		var err error
		run, err = tx.Runs().Get(ctx, c.Scope, c.RunID)
		return err
	}) != nil {
		return nil
	}
	var out []string
	for _, n := range run.Definition.Tools {
		if t, ok := e.tools.Get(n); ok && n != "js_eval" && t.Spec().Effect == tool.EffectReadOnly {
			out = append(out, n)
		}
	}
	return out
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
