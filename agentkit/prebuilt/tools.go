package prebuilt

import (
	"context"
	"errors"
	"fmt"
	"path"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// ——— ToolCallLimit ———

// ToolCallLimitConfig caps tool calls. Keys are tool names or globs, "*"
// is the default; the most specific key applies (exact > longest glob >
// "*"). Run counts calls since the last user input, Thread the whole
// conversation.
type ToolCallLimitConfig struct {
	Run    map[string]int
	Thread map[string]int
}

// ToolCallLimit blocks calls over a limit with an error result asking the
// model to finish (LangChain's ToolCallLimitMiddleware, exit "continue").
// Counting replays the thread's tool calls in order, so parallel calls in
// one reply and recovered threads count exactly.
func ToolCallLimit(cfg ToolCallLimitConfig) agentkit.Middleware {
	return agentkit.WrapToolCall("tool_limit", func(ctx context.Context, c *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
		msgs := agentkit.Messages.Get(c.State)
		if blocked, scope, n, used := replayLimits(msgs, cfg, c.ID, c.Name); blocked {
			agentkit.EmitNote(ctx, agentkit.Note{Middleware: "tool_limit", Hook: "wrap_tool_call",
				Note: fmt.Sprintf("%s blocked: %d/%d calls in %s", c.Name, used, n, scope)})
			return tool.TextResult(fmt.Sprintf("tool call limit reached: %s may be called at most %d times in %s. "+
				"Do not call it again; finish the task with the information you already have.", c.Name, n, scope), true), nil
		}
		return next(ctx, c)
	})
}

// limitFor picks the most specific matching limit.
func limitFor(m map[string]int, name string) (int, string, bool) {
	if n, ok := m[name]; ok {
		return n, name, true
	}
	best, bestKey := 0, ""
	for k, n := range m {
		if k == "*" {
			continue
		}
		if ok, _ := path.Match(k, name); ok && len(k) > len(bestKey) {
			best, bestKey = n, k
		}
	}
	if bestKey != "" {
		return best, bestKey, true
	}
	if n, ok := m["*"]; ok {
		return n, "*", true
	}
	return 0, "", false
}

// replayLimits replays the thread's tool calls in order up to callID: an
// attempt ran only if no limit blocked it, and only attempts that ran
// count. It reports whether callID is blocked, by which scope's limit.
func replayLimits(msgs []schema.Message, cfg ToolCallLimitConfig, callID, name string) (blocked bool, scope string, limit, used int) {
	type lim struct {
		m     map[string]int
		scope string
		used  map[string]int // bucket → calls that ran
	}
	lims := []*lim{{cfg.Run, "this run", map[string]int{}}, {cfg.Thread, "this conversation", map[string]int{}}}
	bucket := func(key, tool string) string {
		if key == "*" {
			return "*\x00" + tool
		}
		return key
	}
	check := func(l *lim, tool string) (bool, int, int) {
		n, key, ok := limitFor(l.m, tool)
		if !ok {
			return false, 0, 0
		}
		u := l.used[bucket(key, tool)]
		return u >= n, n, u
	}
	for _, m := range msgs {
		if isUserInput(m) {
			lims[0].used = map[string]int{} // a new run
		}
		for _, b := range m.Content {
			if b.Type != schema.BlockToolUse {
				continue
			}
			active := lims
			if b.ToolCallID == callID {
				for _, l := range active {
					if over, n, u := check(l, name); over {
						return true, l.scope, n, u
					}
				}
				return false, "", 0, 0
			}
			ran := true
			for _, l := range active {
				if over, _, _ := check(l, b.ToolName); over {
					ran = false
				}
			}
			if !ran {
				continue
			}
			for _, l := range active {
				for key := range l.m {
					if key == b.ToolName || key == "*" {
						l.used[bucket(key, b.ToolName)]++
					} else if ok, _ := path.Match(key, b.ToolName); ok {
						l.used[key]++
					}
				}
			}
		}
	}
	return false, "", 0, 0
}

// ——— ToolRetry ———

// ToolRetryConfig tunes ToolRetry.
type ToolRetryConfig struct {
	// MaxRetries (default 2) with Backoff (default 1s) doubled each time.
	MaxRetries int
	Backoff    time.Duration
	// Tools are globs to retry; empty = every read-only tool (a retried
	// write could apply twice).
	Tools []string
	// OnAnyError also retries error results that do not look transient.
	OnAnyError bool
}

var transientRe = regexp.MustCompile(`(?i)timeout|timed out|temporar|unavailable|rate.?limit|too many requests|\b429\b|\b50[234]\b|connection (reset|refused)|\bEOF\b|try again`)

// ToolRetry retries failed tool calls with exponential backoff (LangChain's
// ToolRetryMiddleware): errors, and error results that look transient.
func ToolRetry(cfg ToolRetryConfig) agentkit.Middleware {
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = 2
	}
	if cfg.Backoff <= 0 {
		cfg.Backoff = time.Second
	}
	return agentkit.WrapToolCall("tool_retry", func(ctx context.Context, c *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
		applies := c.Tool != nil && c.Tool.Spec().Effect == tool.EffectReadOnly
		if len(cfg.Tools) > 0 {
			applies = matchGlob(cfg.Tools, c.Name)
		}
		if !applies {
			return next(ctx, c)
		}
		for i := 0; ; i++ {
			res, err := next(ctx, c)
			retryable := (err != nil && !isPause(err)) || (res.IsError && (cfg.OnAnyError || transientRe.MatchString(schema.Text(res.Content))))
			if !retryable || i >= cfg.MaxRetries || ctx.Err() != nil {
				if i > 0 {
					agentkit.EmitNote(ctx, agentkit.Note{Middleware: "tool_retry", Hook: "wrap_tool_call", Note: fmt.Sprintf("%s retried %d time(s)", c.Name, i)})
				}
				return res, err
			}
			select {
			case <-ctx.Done():
				return res, err
			case <-time.After(cfg.Backoff << i):
			}
		}
	})
}

// ——— ToolError ———

// ToolError turns a tool's Go error into the result the model sees
// (LangChain's tool error handling); format returns the text (nil = the
// error message with a hint to adjust the call). Pauses and cancellations
// pass through.
func ToolError(format func(call *agentkit.ToolCall, err error) string) agentkit.Middleware {
	return agentkit.WrapToolCall("tool_error", func(ctx context.Context, c *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
		res, err := next(ctx, c)
		if err == nil || isPause(err) || ctx.Err() != nil {
			return res, err
		}
		text := fmt.Sprintf("Error running %s: %v. Fix the arguments or try another approach.", c.Name, err)
		if format != nil {
			text = format(c, err)
		}
		return tool.TextResult(text, true), nil
	})
}

// ——— ModelRefusal ———

// ErrModelRefused is returned by ModelRefusal when the model refuses.
var ErrModelRefused = errors.New("prebuilt: the model refused")

// ModelRefusal turns a refusal (stop reason "refusal") into ErrModelRefused
// (LangChain's ModelRefusalMiddleware), so a ModelFallback placed before it
// tries the next model. keepAnswer instead ends the run with the refusal
// as the answer.
func ModelRefusal(keepAnswer bool) agentkit.Middleware {
	return agentkit.WrapModelCall("model_refusal", func(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
		resp, err := next(ctx, r)
		if err != nil || resp == nil || resp.Message == nil || resp.Message.StopReason != schema.StopRefusal {
			return resp, err
		}
		if keepAnswer {
			out := *resp
			out.Jump = agentkit.JumpEnd
			return &out, nil
		}
		return nil, fmt.Errorf("%w: %s", ErrModelRefused, strings.TrimSpace(schema.Text(resp.Message.Content)))
	})
}

// ——— ToolEmulator ———

const emulatorSystem = `You emulate a software tool for testing. Given the tool's name, description, input schema and the call's arguments, reply with only the tool's plausible output (no commentary, no code fences unless the tool would output them). Keep it short and consistent with the arguments.`

// ToolEmulator answers the listed tools (globs, "*" = all) with model
// instead of running them (LangChain's LLMToolEmulator) — tests and demos
// where tools must not touch the world.
func ToolEmulator(m model.Model, tools ...string) agentkit.Middleware {
	return agentkit.WrapToolCall("tool_emulator", func(ctx context.Context, c *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
		if !matchGlob(tools, c.Name) {
			return next(ctx, c)
		}
		var spec tool.Spec
		if c.Tool != nil {
			spec = c.Tool.Spec()
		}
		prompt := fmt.Sprintf("Tool: %s\nDescription: %s\nInput schema: %s\nArguments: %s",
			c.Name, spec.Description, strings.TrimSpace(string(spec.InputSchema)), string(c.Input))
		if m == nil {
			return tool.TextResult("tool emulator: no model to emulate "+c.Name+" with", true), nil
		}
		st, err := m.Stream(ctx, &model.Request{System: emulatorSystem, ToolChoice: "none", MaxOutputTokens: 1500,
			Messages: []schema.Message{agentkit.UserText(prompt)}})
		if err != nil {
			return tool.TextResult("tool emulator: "+err.Error(), true), nil
		}
		msg, err := model.Collect(st, nil)
		if err != nil {
			return tool.TextResult("tool emulator: "+err.Error(), true), nil
		}
		agentkit.EmitNote(ctx, agentkit.Note{Middleware: "tool_emulator", Hook: "wrap_tool_call", Note: "emulated " + c.Name + " (the tool did not run)"})
		return tool.TextResult(schema.Text(msg.Content), false), nil
	})
}

func isPause(err error) bool { return kernel.IsInterrupt(err) }

// ——— ModelCallLimit ———

// ModelCallLimitConfig caps model calls per thread (with the engine: per
// task, the counter is task-level state) and per run (0 = no cap);
// Message is the answer once a cap is reached.
type ModelCallLimitConfig struct {
	Thread, Run int
	Message     string
}

// modelCalls counts model calls (deltas, summed).
var modelCalls = kernel.NewReducedChannel("model_limit_calls", func(old, upd int) int { return old + upd })

type modelCallLimit struct{ cfg ModelCallLimitConfig }

// ModelCallLimit ends the run with Message instead of calling the model
// once a cap is reached (LangChain's ModelCallLimitMiddleware, exit "end").
// The thread count is a counter channel; the run count is the assistant
// replies since the last user input.
func ModelCallLimit(cfg ModelCallLimitConfig) agentkit.Middleware { return modelCallLimit{cfg} }

func (modelCallLimit) Name() string                  { return "model_limit" }
func (modelCallLimit) Channels() []kernel.ChannelDef { return []kernel.ChannelDef{modelCalls} }
func (modelCallLimit) Placement() agentkit.Placement {
	return agentkit.Placement{Phase: agentkit.PhaseBudget}
}
func (modelCallLimit) FailMode() agentkit.FailMode { return agentkit.FailClosed }

func (l modelCallLimit) BeforeModel(_ context.Context, c *agentkit.Context) error {
	msgs := c.Messages()
	run := 0
	for _, m := range msgs[runStart(msgs):] {
		if m.Role == schema.RoleAssistant {
			run++
		}
	}
	thread := modelCalls.Get(c.State)
	if (l.cfg.Thread <= 0 || thread < l.cfg.Thread) && (l.cfg.Run <= 0 || run < l.cfg.Run) {
		c.Write(modelCalls.Set(1))
		return nil
	}
	msg := l.cfg.Message
	if msg == "" {
		msg = fmt.Sprintf("Stopped: the model call limit (%d) was reached.", max(l.cfg.Thread, l.cfg.Run))
	}
	id := "model-limit"
	if len(msgs) > 0 {
		id += "-" + msgs[len(msgs)-1].ID
	}
	m := schema.Message{ID: id, Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: msg}}}
	c.Write(agentkit.Messages.Set([]schema.Message{m}))
	c.JumpTo(agentkit.JumpEnd)
	return nil
}

// ——— Budget ———

// BudgetConfig bounds one run (since the last user input); 0 = no bound.
type BudgetConfig struct {
	MaxTurns        int           // model calls
	MaxInputTokens  int           // summed over the run's replies (input + cache)
	MaxOutputTokens int           // output + reasoning
	MaxDuration     time.Duration // wall time since the user input
	// WrapUp replaces the wrap-up instruction sent once a budget is
	// exhausted ("" = the built-in one).
	WrapUp string
}

const wrapUpPrompt = "[budget] The budget for this task is exhausted. Do not call tools. Reply with a short summary: what was done, what remains, and how to continue."

// Budget enforces per-run budgets like the engine: once one is exhausted
// the model gets one tool-free wrap-up call (what was done, what remains)
// and the run ends. Usage is read from the run's stored replies, so the
// decision is the same when a thread is recovered.
func Budget(cfg BudgetConfig) agentkit.Middleware {
	return agentkit.WrapModelCall("budget", func(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
		msgs := r.Messages
		from := runStart(msgs)
		turns, in, out := 0, 0, 0
		for _, m := range msgs[from:] {
			if m.Role != schema.RoleAssistant {
				continue
			}
			turns++
			if u := m.Usage; u != nil {
				in += int(u.InputTokens + u.CacheReadTokens + u.CacheWriteTokens)
				out += int(u.OutputTokens + u.ReasoningTokens)
			}
		}
		why := ""
		switch {
		case cfg.MaxTurns > 0 && turns >= cfg.MaxTurns:
			why = fmt.Sprintf("max_turns %d reached", cfg.MaxTurns)
		case cfg.MaxInputTokens > 0 && in >= cfg.MaxInputTokens:
			why = fmt.Sprintf("max_input_tokens %d exceeded", cfg.MaxInputTokens)
		case cfg.MaxOutputTokens > 0 && out >= cfg.MaxOutputTokens:
			why = fmt.Sprintf("max_output_tokens %d exceeded", cfg.MaxOutputTokens)
		case cfg.MaxDuration > 0 && len(msgs) > from && !msgs[from].CreatedAt.IsZero() && time.Since(msgs[from].CreatedAt) >= cfg.MaxDuration:
			why = fmt.Sprintf("max_duration %s exceeded", cfg.MaxDuration)
		}
		if why == "" {
			return next(ctx, r)
		}
		agentkit.EmitNote(ctx, agentkit.Note{Middleware: "budget", Hook: "wrap_model_call", Note: "budget exhausted: " + why + "; wrap-up turn"})
		cp := *r
		cp.Tools, cp.ToolChoice = nil, "none"
		wrap := cfg.WrapUp
		if wrap == "" {
			wrap = wrapUpPrompt
		}
		cp.Messages = append(slices.Clone(r.Messages), schema.Message{ID: "budget-wrapup", Role: schema.RoleUser,
			Content: []schema.Block{{Type: schema.BlockText, Text: wrap}}})
		resp, err := next(ctx, &cp)
		if err != nil || resp == nil {
			return resp, err
		}
		o := *resp
		o.Jump = agentkit.JumpEnd
		return &o, nil
	})
}
