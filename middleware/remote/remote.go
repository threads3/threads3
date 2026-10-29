// Package remote implements external middleware: a runtime.Middleware
// whose decisions come from an HTTP service speaking the threads3
// middleware protocol (agent-design-v0.3/18-external-middleware.md).
//
// The service never touches the run: it receives the data its declared
// scope allows and answers with a declarative decision that this package
// validates strictly and translates into engine operations (guard
// verdicts, result rewrites, ...). Anything malformed, late or out of
// bounds is a failure handled by the middleware's FailMode. Transport —
// endpoint, signing, SSRF guard — belongs to the host and is injected as
// a Caller, so the package has no network code of its own.
//
// Supported hooks (P1): before_tool_call, after_tool_call, after_agent.
package remote

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/runtime"
)

// Protocol is the protocol version this package speaks.
const Protocol = "middleware/v1"

// Hook names of the protocol.
const (
	HookBeforeToolCall = "before_tool_call"
	HookAfterToolCall  = "after_tool_call"
	HookAfterAgent     = "after_agent"
)

// SupportedHooks are the hooks this version implements.
var SupportedHooks = []string{HookBeforeToolCall, HookAfterToolCall, HookAfterAgent}

// Limits of the protocol.
const (
	MaxResponse    = 64 << 10
	MaxNote        = 500
	DefaultMaxChar = 8000
	MinTimeout     = 200 * time.Millisecond
	MaxTimeout     = 10 * time.Second
	DefaultTimeout = 2 * time.Second
)

// Spec is the registered description of an external middleware.
type Spec struct {
	ID       string    `json:"id"`
	Revision int       `json:"revision"`
	Hooks    []string  `json:"hooks"`
	Scope    DataScope `json:"data_scope"`
	// Fail: FailOpen or FailClosed; FailDefault is closed for the tool
	// guards and open for every other hook.
	Fail    runtime.FailMode  `json:"-"`
	Timeout time.Duration     `json:"-"`
	Place   runtime.Placement `json:"place,omitempty"`
}

// DataScope declares what the service may receive (§5). The zero value
// sends nothing optional.
type DataScope struct {
	// ToolInput sends tool inputs to the tool hooks.
	ToolInput bool `json:"tool_input,omitempty"`
	// ToolResult sends tool results to after_tool_call.
	ToolResult bool `json:"tool_result,omitempty"`
	// RunResult sends the final answer to after_agent.
	RunResult bool `json:"run_result,omitempty"`
	// MaxChars truncates every text sent (default 8000, 100–64000).
	MaxChars int `json:"max_chars,omitempty"`
}

// Validate checks a spec against the protocol.
func (s Spec) Validate() error {
	if s.ID == "" {
		return errors.New("缺少 id")
	}
	if len(s.Hooks) == 0 {
		return errors.New("至少接入一个钩子")
	}
	for _, h := range s.Hooks {
		if !slices.Contains(SupportedHooks, h) {
			return fmt.Errorf("钩子 %q 暂不支持（可选：%s）", h, strings.Join(SupportedHooks, "、"))
		}
	}
	if s.Timeout != 0 && (s.Timeout < MinTimeout || s.Timeout > MaxTimeout) {
		return fmt.Errorf("超时需在 %d–%d 毫秒之间", MinTimeout.Milliseconds(), MaxTimeout.Milliseconds())
	}
	if m := s.Scope.MaxChars; m != 0 && (m < 100 || m > 64000) {
		return errors.New("文本截断上限需在 100–64000 之间")
	}
	return nil
}

// Request is one protocol request (§4.2); the host marshals it as the
// body and signs it.
type Request struct {
	Protocol   string          `json:"protocol"`
	Hook       string          `json:"hook"`
	Delivery   string          `json:"delivery"`
	Middleware MiddlewareRef   `json:"middleware"`
	Agent      AgentRef        `json:"agent"`
	Run        RunRef          `json:"run"`
	Config     json.RawMessage `json:"config,omitempty"`
	Data       map[string]any  `json:"data"`
	Simulation bool            `json:"simulation,omitempty"`
}

type MiddlewareRef struct {
	ID       string `json:"id"`
	Revision int    `json:"revision"`
}

type AgentRef struct {
	Name    string `json:"name"`
	Version int    `json:"version"`
}

type RunRef struct {
	RunID  string `json:"run_id"`
	TaskID string `json:"task_id"`
}

// Caller sends a request and returns the 2xx response body (every
// transport failure — network, non-2xx, redirect, oversize — is an error).
// ctx carries the middleware's timeout.
type Caller func(ctx context.Context, req *Request) ([]byte, error)

// Middleware is an external middleware bound to one agent.
type Middleware struct {
	Spec Spec
	// Agent / AgentVersion identify the agent in requests.
	Agent        string
	AgentVersion int
	// Config is the agent's configuration for this middleware, sent as is.
	Config json.RawMessage
	Call   Caller
	// Breaker is shared by every agent using the registration (may be nil).
	Breaker *Breaker
	// Simulation marks requests from debugging and conformance checks.
	Simulation bool
}

func (m *Middleware) Name() string                 { return m.Spec.ID }
func (m *Middleware) FailMode() runtime.FailMode   { return m.Spec.Fail }
func (m *Middleware) Placement() runtime.Placement { return m.Spec.Place }
func (m *Middleware) MarshalJSON() ([]byte, error) { return json.Marshal(m.Spec) }
func (m *Middleware) hooked(hook string) bool      { return slices.Contains(m.Spec.Hooks, hook) }
func (m *Middleware) closed(guard bool) bool {
	if m.Spec.Fail == runtime.FailDefault {
		return guard
	}
	return m.Spec.Fail == runtime.FailClosed
}

// ——— the exchange ———

// ErrBreakerOpen is the failure while the circuit breaker is open.
var ErrBreakerOpen = errors.New("熔断中：连续失败过多，暂停外呼")

// Delivery is the idempotency id of a request (§4.2): the same
// registration revision, hook, run, key and data give the same id.
func Delivery(spec Spec, hook, runID, key string, data any) string {
	raw, _ := json.Marshal(data)
	h := sha256.New()
	fmt.Fprintf(h, "%s\x00%d\x00%s\x00%s\x00%s\x00", spec.ID, spec.Revision, hook, runID, key)
	h.Write(raw)
	return "d_" + hex.EncodeToString(h.Sum(nil))[:32]
}

type envelope struct {
	Protocol string          `json:"protocol"`
	Decision json.RawMessage `json:"decision,omitempty"`
	Note     string          `json:"note,omitempty"`
}

// exchange sends one request and decodes the decision into dec (a pointer
// to the hook's decision struct). It returns the service's note.
func (m *Middleware) exchange(ctx context.Context, hook string, run RunRef, key string, data map[string]any, dec any) (string, time.Duration, error) {
	if m.Call == nil {
		return "", 0, errors.New("未配置外呼")
	}
	if m.Breaker != nil && !m.Breaker.Allow() {
		return "", 0, ErrBreakerOpen
	}
	timeout := m.Spec.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	req := &Request{Protocol: Protocol, Hook: hook, Delivery: Delivery(m.Spec, hook, run.RunID, key, data),
		Middleware: MiddlewareRef{m.Spec.ID, m.Spec.Revision}, Agent: AgentRef{m.Agent, m.AgentVersion}, Run: run,
		Config: m.Config, Data: data, Simulation: m.Simulation}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	start := time.Now()
	body, err := m.Call(cctx, req)
	took := time.Since(start)
	if err == nil {
		err = decode(body, dec)
	}
	note := ""
	if err == nil {
		var env envelope
		_ = json.Unmarshal(body, &env)
		note = clip(env.Note, MaxNote)
	}
	if m.Breaker != nil {
		m.Breaker.Record(err == nil)
	}
	return note, took, err
}

// decode validates the envelope and the decision strictly: unknown
// fields anywhere are a failure, so a decision this version does not
// understand never passes as "no change".
func decode(body []byte, dec any) error {
	if len(body) > MaxResponse {
		return errors.New("响应超过 64 KiB")
	}
	var env envelope
	d := json.NewDecoder(bytes.NewReader(body))
	d.DisallowUnknownFields()
	if err := d.Decode(&env); err != nil {
		return fmt.Errorf("响应不是合法的协议信封：%v", err)
	}
	if env.Protocol != Protocol {
		return fmt.Errorf("响应协议 %q 与请求不一致（应为 %s）", env.Protocol, Protocol)
	}
	if len(bytes.TrimSpace(env.Decision)) == 0 || string(bytes.TrimSpace(env.Decision)) == "null" {
		return nil
	}
	dd := json.NewDecoder(bytes.NewReader(env.Decision))
	dd.DisallowUnknownFields()
	if err := dd.Decode(dec); err != nil {
		return fmt.Errorf("决定不合法或包含此钩子不允许的字段：%v", err)
	}
	return nil
}

// clip truncates s to n runes.
func clip(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	r := []rune(s)
	return string(r[:n])
}

// text applies the scope's truncation and reports whether it cut.
func (m *Middleware) text(s string) (string, bool) {
	n := m.Spec.Scope.MaxChars
	if n <= 0 {
		n = DefaultMaxChar
	}
	out := clip(s, n)
	return out, out != s
}

// ——— hooks ———

type guardDecision struct {
	Verdict string `json:"verdict,omitempty"` // allow | ask | deny
	Reason  string `json:"reason,omitempty"`
}

func (m *Middleware) toolData(c *runtime.ToolCall) map[string]any {
	data := map[string]any{"tool": c.Spec.Name, "effect": string(c.Spec.Effect)}
	if m.Spec.Scope.ToolInput {
		in, cut := m.text(string(c.Input))
		if cut {
			data["input_text"], data["truncated"] = in, true
		} else {
			data["input"] = json.RawMessage(c.Input)
		}
	} else {
		data["omitted"] = []string{"input"}
	}
	return data
}

func (m *Middleware) trace(event string, took time.Duration, decision, note string, err error) hooks.Trace {
	t := hooks.Trace{Event: event, Matcher: m.Spec.ID, Decision: decision, DurationMS: took.Milliseconds(), Output: note}
	if err != nil {
		t.Err = err.Error()
	}
	return t
}

// BeforeToolCall asks the service for a guard verdict (allow / ask /
// deny; tighten-only like every guard).
func (m *Middleware) BeforeToolCall(ctx context.Context, c *runtime.ToolCall) hooks.PreOutcome {
	if !m.hooked(HookBeforeToolCall) {
		return hooks.PreOutcome{}
	}
	var dec guardDecision
	note, took, err := m.exchange(ctx, HookBeforeToolCall, RunRef{c.RunID, c.TaskID}, c.CallID, m.toolData(c), &dec)
	if err == nil {
		switch dec.Verdict {
		case "", "allow", "ask", "deny":
		default:
			err = fmt.Errorf("verdict %q 不合法（allow / ask / deny）", dec.Verdict)
		}
	}
	if err != nil {
		out := hooks.PreOutcome{}
		decision := ""
		if m.closed(true) {
			out.Decision, out.Reason, decision = hooks.DecDeny, "外部中间件 "+m.Spec.ID+" 不可用（"+err.Error()+"），按失败即拦截处理", "deny"
		}
		out.Traces = []hooks.Trace{m.trace(hooks.EventPreToolUse, took, decision, note, err)}
		return out
	}
	out := hooks.PreOutcome{Reason: clip(dec.Reason, 1024)}
	switch dec.Verdict {
	case "deny":
		out.Decision = hooks.DecDeny
	case "ask":
		out.Decision = hooks.DecAsk
	}
	out.Traces = []hooks.Trace{m.trace(hooks.EventPreToolUse, took, dec.Verdict, note, nil)}
	return out
}

type resultDecision struct {
	Text    *string `json:"text,omitempty"`
	Append  string  `json:"append,omitempty"`
	IsError bool    `json:"is_error,omitempty"`
}

// AfterToolCall lets the service rewrite, annotate or flag a result.
func (m *Middleware) AfterToolCall(ctx context.Context, c *runtime.ToolCall, text string, isErr bool) hooks.PostOutcome {
	if !m.hooked(HookAfterToolCall) {
		return hooks.PostOutcome{}
	}
	data := m.toolData(c)
	data["is_error"] = isErr
	if m.Spec.Scope.ToolResult {
		res, cut := m.text(text)
		data["result"] = res
		if cut {
			data["truncated"] = true
		}
	} else {
		om, _ := data["omitted"].([]string)
		data["omitted"] = append(om, "result")
	}
	var dec resultDecision
	note, took, err := m.exchange(ctx, HookAfterToolCall, RunRef{c.RunID, c.TaskID}, c.CallID, data, &dec)
	if err != nil {
		out := hooks.PostOutcome{Traces: []hooks.Trace{m.trace(hooks.EventPostToolUse, took, "", note, err)}}
		if m.closed(true) {
			withheld := "[结果已被拦截：外部中间件 " + m.Spec.ID + " 不可用]"
			out.Text, out.IsError = &withheld, true
		}
		return out
	}
	out := hooks.PostOutcome{Text: dec.Text, Append: clip(dec.Append, 4000), IsError: dec.IsError,
		Traces: []hooks.Trace{m.trace(hooks.EventPostToolUse, took, "", note, nil)}}
	if out.Text != nil {
		t := clip(*out.Text, 256<<10)
		out.Text = &t
	}
	return out
}

// AfterAgent notifies the service of a finished run (the response body's
// decision must be empty).
func (m *Middleware) AfterAgent(ctx context.Context, r runtime.AgentResult) error {
	if !m.hooked(HookAfterAgent) {
		return nil
	}
	data := map[string]any{"status": r.Status}
	if m.Spec.Scope.RunResult {
		res, cut := m.text(r.Result)
		data["result"] = res
		if cut {
			data["truncated"] = true
		}
	} else {
		data["omitted"] = []string{"result"}
	}
	var none struct{}
	_, _, err := m.exchange(ctx, HookAfterAgent, RunRef{r.RunID, r.TaskID}, "", data, &none)
	return err
}

// Requires: an after_agent notification sends data out on its own.
func (m *Middleware) Requires() []runtime.Permission {
	if m.hooked(HookAfterAgent) {
		return []runtime.Permission{runtime.PermNetwork}
	}
	return nil
}

// ——— circuit breaker ———

// Breaker opens after Threshold consecutive failures for Cooldown; the
// first call after the cooldown is a probe — its failure reopens at once.
type Breaker struct {
	Threshold int
	Cooldown  time.Duration
	Now       func() time.Time

	mu        sync.Mutex
	fails     int
	openUntil time.Time
	tripped   bool
}

// NewBreaker returns the protocol's default breaker (5 failures, 30 s).
func NewBreaker() *Breaker { return &Breaker{Threshold: 5, Cooldown: 30 * time.Second} }

func (b *Breaker) now() time.Time {
	if b.Now != nil {
		return b.Now()
	}
	return time.Now()
}

// Allow reports whether a call may go out.
func (b *Breaker) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return !b.now().Before(b.openUntil)
}

// Record notes a call's outcome.
func (b *Breaker) Record(ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if ok {
		b.fails, b.tripped = 0, false
		return
	}
	b.fails++
	if b.tripped || b.fails >= b.Threshold {
		b.openUntil, b.fails, b.tripped = b.now().Add(b.Cooldown), 0, true
	}
}

// Open reports whether the breaker is open now.
func (b *Breaker) Open() bool { return !b.Allow() }
