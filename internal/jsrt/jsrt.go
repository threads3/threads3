// Package jsrt runs one JavaScript evaluation in QuickJS compiled to
// WebAssembly (fastschema/qjs on wazero) for the interpreters of the
// engine (js_eval) and of deep agents (eval): an empty, size-capped
// scratch directory is the only mount, std/os are removed, the heap is
// capped, script time is bounded (paused while the host works) and so is
// the whole evaluation. Host functions bridge tool calls and sub-agents.
package jsrt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/fastschema/qjs"

	"github.com/threads3/framework/internal/clip"
)

// Config is one evaluation's limits and host bindings.
type Config struct {
	// MemoryMB caps the heap (default 64).
	MemoryMB int
	// Timeout bounds the script's own time (default 20s): time spent in
	// host functions marked Async does not count.
	Timeout time.Duration
	// MaxWall bounds the whole evaluation, host calls included (default
	// 30m).
	MaxWall time.Duration
	// MaxScratch caps the scratch directory (default 8 MiB); MaxOut the
	// console output and the result (default 64 KiB each).
	MaxScratch int64
	MaxOut     int
	// Tools are exposed as tools.<camelName>(args), each calling Call
	// with the tool's name and the JSON arguments.
	Tools []string
	Call  func(ctx context.Context, name string, input json.RawMessage) (string, error)
	// State is the initial globalThis.state (default {}).
	State json.RawMessage
	// Funcs are further host functions (globals); Prelude is JS run after
	// the tools and state are set up (e.g. wrappers around Funcs).
	Funcs   map[string]Func
	Prelude string
}

// Func is a host function. Async ones return a promise and pause the
// script clock while they run; args are the JS arguments as strings.
type Func struct {
	Async bool
	Fn    func(ctx context.Context, args []string) (string, error)
}

// Result is a finished evaluation.
type Result struct {
	// Console is the captured console output (trailing newlines trimmed).
	Console string
	// Value is the returned value as JSON ("" = no return value),
	// truncated to MaxOut.
	Value string
	// State is globalThis.state as JSON after a successful evaluation.
	State json.RawMessage
}

// ErrLimit reports an evaluation stopped by its time, memory or scratch
// limits.
var ErrLimit = errors.New("stopped: time, memory or scratch limit exceeded")

// Stop wraps an error a host function returns to end the evaluation at
// once (e.g. a nested call waiting for approval): Run returns err itself.
func Stop(err error) error { return stopErr{err} }

type stopErr struct{ err error }

func (s stopErr) Error() string { return s.err.Error() }
func (s stopErr) Unwrap() error { return s.err }

// Camel turns snake_case / kebab-case / dotted names into camelCase
// (web_search → webSearch).
func Camel(name string) string {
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

func (c *Config) defaults() {
	if c.MemoryMB <= 0 {
		c.MemoryMB = 64
	}
	if c.Timeout <= 0 {
		c.Timeout = 20 * time.Second
	}
	if c.MaxWall <= 0 {
		c.MaxWall = 30 * time.Minute
	}
	if c.MaxScratch <= 0 {
		c.MaxScratch = 8 << 20
	}
	if c.MaxOut <= 0 {
		c.MaxOut = 64 << 10
	}
	if len(c.State) == 0 {
		c.State = json.RawMessage("{}")
	}
}

// Run evaluates code as the body of an async function. A script error
// returns the console output with the error; ErrLimit and Stop errors
// return no result.
func Run(ctx context.Context, cfg Config, code string) (res Result, err error) {
	cfg.defaults()
	var stopped error
	var mu sync.Mutex
	// a module killed by the limits makes later qjs calls panic: report
	// that as the limit, never as a crash of the caller
	defer func() {
		if r := recover(); r != nil {
			res, err = Result{}, ErrLimit
		}
		mu.Lock()
		defer mu.Unlock()
		if stopped != nil {
			res, err = Result{}, stopped
		}
	}()
	scratch, err := os.MkdirTemp("", "t3js-")
	if err != nil {
		return Result{}, err
	}
	defer os.RemoveAll(scratch)
	// the interpreter gets its own context: creating it may compile the
	// WASM module once (slow); the evaluation budget starts after that
	rctx, kill := context.WithCancel(context.Background())
	defer kill()
	console := clip.NewWriter(cfg.MaxOut)
	rt, err := qjs.New(qjs.Option{CWD: scratch, Context: rctx, CloseOnContextDone: true,
		MemoryLimit: cfg.MemoryMB << 20, MaxStackSize: 1 << 20, Stdout: console, Stderr: console})
	if err != nil {
		return Result{}, fmt.Errorf("interpreter unavailable: %w", err)
	}
	defer func() {
		defer func() { _ = recover() }() // freeing a module killed by the limits fails
		rt.Close()
	}()
	ctx, cancel := context.WithTimeout(ctx, cfg.MaxWall)
	defer cancel()
	clock := startClock(cfg.Timeout, cancel)
	defer clock.stop()
	go func() {
		<-ctx.Done()
		kill() // stops the WASM module (CloseOnContextDone)
	}()
	go watchScratch(ctx, scratch, cfg.MaxScratch, cancel)

	jc := rt.Context()
	host := func(f Func, args []string) (string, error) {
		if f.Async {
			clock.pause()
			defer clock.resume()
		}
		out, err := f.Fn(ctx, args)
		if s := (stopErr{}); errors.As(err, &s) {
			mu.Lock()
			stopped = s.err
			mu.Unlock()
			cancel()
		}
		return out, err
	}
	argsOf := func(this *qjs.This) []string {
		var out []string
		for _, a := range this.Args() {
			out = append(out, a.String())
		}
		return out
	}
	funcs := map[string]Func{}
	for n, f := range cfg.Funcs {
		funcs[n] = f
	}
	if cfg.Call != nil {
		funcs["__t3_call"] = Func{Async: true, Fn: func(ctx context.Context, args []string) (string, error) {
			if len(args) < 2 {
				return "", errors.New("bad call")
			}
			return cfg.Call(ctx, args[0], json.RawMessage(args[1]))
		}}
	}
	for name, f := range funcs {
		if f.Async {
			jc.SetAsyncFunc(name, func(this *qjs.This) {
				out, err := host(f, argsOf(this))
				if err != nil {
					this.Promise().Reject(this.Context().NewError(err))
					return
				}
				this.Promise().Resolve(this.Context().NewString(out))
			})
			continue
		}
		jc.SetFunc(name, func(this *qjs.This) (*qjs.Value, error) {
			out, err := host(f, argsOf(this))
			if err != nil {
				return nil, err
			}
			return this.Context().NewString(out), nil
		})
	}
	var prelude strings.Builder
	state, _ := json.Marshal(string(cfg.State))
	fmt.Fprintf(&prelude, "delete globalThis.std; delete globalThis.os; globalThis.tools = {};\nglobalThis.state = JSON.parse(%s);\n", state)
	for _, n := range cfg.Tools {
		fmt.Fprintf(&prelude, "tools[%q] = (a) => __t3_call(%q, JSON.stringify(a === undefined ? {} : a));\n", Camel(n), n)
	}
	prelude.WriteString("Object.freeze(globalThis.tools);\n")
	prelude.WriteString(cfg.Prelude)
	v, err := jc.Eval("prelude.js", qjs.Code(prelude.String()))
	if err != nil {
		return Result{}, fmt.Errorf("interpreter setup: %w", err)
	}
	v.Free()
	val, err := jc.Eval("main.js", qjs.Code("(async () => {\n"+code+"\n})().then((r) => r === undefined ? undefined : JSON.stringify(r))"))
	if err == nil && val.IsPromise() {
		val, err = val.Await()
	}
	res.Console = strings.TrimRight(console.String(), "\n")
	if ctx.Err() != nil {
		panic("limit") // the module is gone: no Free calls (recovered above)
	}
	if err != nil {
		return res, fmt.Errorf("error: %v", err)
	}
	defer val.Free()
	if !val.IsUndefined() {
		if res.Value = val.String(); len(res.Value) > cfg.MaxOut {
			res.Value = clip.Bytes(res.Value, cfg.MaxOut) + "…(truncated)"
		}
	}
	sv, err := jc.Eval("state.js", qjs.Code(`JSON.stringify(globalThis.state === undefined ? null : globalThis.state)`))
	if err != nil {
		return res, fmt.Errorf("state not saved: %v", err)
	}
	res.State = json.RawMessage(sv.String())
	sv.Free()
	return res, nil
}

// Text renders a result as the interpreters report it to the model.
func (r Result) Text() string {
	out := "(no return value)"
	if r.Value != "" {
		out = r.Value
	}
	return r.Prefix() + "result:\n" + out
}

// Prefix is the console section ("" without output).
func (r Result) Prefix() string {
	if r.Console == "" {
		return ""
	}
	return "console:\n" + r.Console + "\n\n"
}

// watchScratch cancels the evaluation once the scratch mount exceeds max.
func watchScratch(ctx context.Context, dir string, max int64, cancel func()) {
	t := time.NewTicker(100 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			var n int64
			_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
				if err == nil && !d.IsDir() {
					if fi, err := d.Info(); err == nil {
						n += fi.Size()
					}
				}
				return nil
			})
			if n > max {
				cancel()
				return
			}
		}
	}
}

// clock is the script-time budget: paused while the host works (tool
// calls, sub-agents), fire runs once it is spent.
type clock struct {
	mu     sync.Mutex
	left   time.Duration
	since  time.Time
	paused int
	t      *time.Timer
	fire   func()
}

func startClock(d time.Duration, fire func()) *clock {
	return &clock{left: d, since: time.Now(), fire: fire, t: time.AfterFunc(d, fire)}
}

func (k *clock) pause() {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.paused == 0 {
		k.t.Stop()
		k.left -= time.Since(k.since)
	}
	k.paused++
}

func (k *clock) resume() {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.paused--; k.paused == 0 {
		k.since = time.Now()
		k.t = time.AfterFunc(max(k.left, 0), k.fire)
	}
}

func (k *clock) stop() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.t.Stop()
	k.paused = 1 << 30
}
