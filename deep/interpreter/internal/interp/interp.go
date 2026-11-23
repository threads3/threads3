// Package interp is the evaluation shared by the two interpreter tools —
// deep's `eval` and the engine's `js_eval`: JavaScript in internal/jsrt
// with bridged tool calls through the agent's tool pipeline. The hosts
// keep what differs: the tool's name and description, where `state`
// lives and how task() starts sub-agents.
package interp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/deep/interpreter/internal/jsrt"
	"github.com/threads3/threads3/internal/clip"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/tool"
)

// MaxOut caps the console output, the result and each bridged call's text.
const MaxOut = 64 << 10

// Config is one evaluation.
type Config struct {
	// MemoryMB, Timeout (script time) and MaxWall (the whole evaluation)
	// bound the interpreter (jsrt defaults when zero); MaxCalls the bridged
	// calls (default 100).
	MemoryMB int
	Timeout  time.Duration
	MaxWall  time.Duration
	MaxCalls int
	// MaxScratch caps the scratch directory (jsrt default when zero).
	MaxScratch int64
	// Tools are the bridged tools by name, callable as tools.<camelName>.
	Tools map[string]tool.Spec
	// State is the initial `state` (default {}).
	State json.RawMessage
	// Funcs and Prelude add host functions (e.g. task()).
	Funcs   map[string]jsrt.Func
	Prelude string
}

// Result is a finished evaluation: the text for the model, whether it
// failed, and the new `state` (nil when unchanged or not saved: a failed
// evaluation keeps the previous one).
type Result struct {
	Text    string
	IsError bool
	State   json.RawMessage
}

// Eval runs code as the body of an async function. Bridged calls go
// through agentkit.CallTool — the agent's wrap_tool_call chain (limits,
// guards, approvals), journaled — so they are checked like direct calls,
// and when one waits for a person the evaluation stops with that pause:
// Eval returns the kernel interrupt for the tool to return as is. Once it
// is answered the tool runs again; the script runs from the start and
// calls that already finished answer from the journal (never twice), so
// scripts must be deterministic.
func Eval(ctx context.Context, cfg Config, code string) (Result, error) {
	if cfg.MaxCalls <= 0 {
		cfg.MaxCalls = 100
	}
	saved := cfg.State
	if len(saved) == 0 {
		saved = json.RawMessage("{}")
	}
	var calls atomic.Int32
	rc := jsrt.Config{MemoryMB: cfg.MemoryMB, Timeout: cfg.Timeout, MaxWall: cfg.MaxWall, MaxScratch: cfg.MaxScratch, MaxOut: MaxOut,
		State: saved, Tools: slices.Sorted(maps.Keys(cfg.Tools)), Funcs: cfg.Funcs, Prelude: cfg.Prelude,
		Call: func(ctx context.Context, name string, input json.RawMessage) (string, error) {
			if int(calls.Add(1)) > cfg.MaxCalls {
				return "", fmt.Errorf("too many tool calls (max %d)", cfg.MaxCalls)
			}
			return bridged(ctx, cfg.Tools, name, input)
		}}
	res, err := jsrt.Run(ctx, rc, code)
	switch {
	case kernel.IsInterrupt(err):
		return Result{}, err
	case errors.Is(err, jsrt.ErrLimit):
		timeout := cfg.Timeout
		if timeout <= 0 {
			timeout = 20 * time.Second
		}
		return Result{Text: fmt.Sprintf("stopped: time limit (%s), memory or scratch size exceeded", timeout), IsError: true}, nil
	case err != nil:
		return Result{Text: res.Prefix() + err.Error(), IsError: true}, nil
	}
	out := Result{Text: res.Text()}
	if string(res.State) != string(saved) {
		if len(res.State) > MaxOut {
			return Result{Text: res.Prefix() + fmt.Sprintf("state not saved: larger than %d KiB", MaxOut>>10), IsError: true}, nil
		}
		out.State = res.State
	}
	return out, nil
}

// bridged runs one tool call made from code.
func bridged(ctx context.Context, tools map[string]tool.Spec, name string, input json.RawMessage) (string, error) {
	spec, ok := tools[name]
	if !ok {
		return "", fmt.Errorf("%s is not callable from this interpreter", name)
	}
	if err := tool.Validate(spec, input); err != nil {
		return "", fmt.Errorf("invalid arguments for %s: %w", name, err)
	}
	res, err := agentkit.CallTool(ctx, name, input)
	switch {
	case kernel.IsInterrupt(err):
		return "", jsrt.Stop(err) // a person decides: the evaluation pauses
	case err != nil:
		return "", fmt.Errorf("%s: %v", name, err)
	}
	var b strings.Builder
	for _, bl := range res.Content {
		b.WriteString(bl.Text)
	}
	text := clip.Bytes(b.String(), MaxOut)
	if res.IsError {
		return "", errors.New(text)
	}
	return text, nil
}
