// Package remote implements external middleware: an agentkit middleware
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
// Supported hooks: before_agent, before_model, after_model,
// prepare_tool_call, before_tool_call, after_tool_call, after_agent.
package remote

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/threads3/framework/i18n"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/internal/clip"
	"github.com/threads3/framework/runtime"
)

// Protocol is the protocol version this package speaks.
const Protocol = "middleware/v1"

// Hook names of the protocol.
const (
	HookBeforeAgent     = "before_agent"
	HookBeforeModel     = "before_model"
	HookAfterModel      = "after_model"
	HookPrepareToolCall = "prepare_tool_call"
	HookBeforeToolCall  = "before_tool_call"
	HookAfterToolCall   = "after_tool_call"
	HookAfterAgent      = "after_agent"
)

// SupportedHooks are the hooks this version implements.
var SupportedHooks = []string{HookBeforeAgent, HookBeforeModel, HookAfterModel, HookPrepareToolCall,
	HookBeforeToolCall, HookAfterToolCall, HookAfterAgent}

// Limits of the protocol.
const (
	MaxResponse    = 64 << 10
	MaxRequest     = 256 << 10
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
	Fail    agentkit.FailMode  `json:"-"`
	Timeout time.Duration      `json:"-"`
	Place   agentkit.Placement `json:"place,omitempty"`
	// Frequency thins out before_model / after_model calls.
	Frequency Frequency `json:"frequency,omitempty"`
}

// DataScope declares what the service may receive (§5). The zero value
// sends nothing optional.
type DataScope struct {
	// Messages selects history for the model hooks: none (default) |
	// last_user | last_turn | window:<n> (1–200) | all.
	Messages string `json:"messages,omitempty"`
	// MessageParts selects the parts of those messages: text (default),
	// tool_calls, tool_results, images (type and size only).
	MessageParts []string `json:"message_parts,omitempty"`
	// System sends the system prompt to the model hooks.
	System bool `json:"system,omitempty"`
	// Tools sends the offered tools to the model hooks: none (default) |
	// names | specs.
	Tools string `json:"tools,omitempty"`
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
		return i18n.Errorf("the id is missing")
	}
	if len(s.Hooks) == 0 {
		return i18n.Errorf("subscribe to at least one hook")
	}
	for _, h := range s.Hooks {
		if !slices.Contains(SupportedHooks, h) {
			return i18n.Errorf("hook %q is not supported (supported: %s)", h, strings.Join(SupportedHooks, i18n.T(", ")))
		}
	}
	if s.Timeout != 0 && (s.Timeout < MinTimeout || s.Timeout > MaxTimeout) {
		return i18n.Errorf("the timeout must be %d–%d ms", MinTimeout.Milliseconds(), MaxTimeout.Milliseconds())
	}
	if m := s.Scope.MaxChars; m != 0 && (m < 100 || m > 64000) {
		return i18n.Errorf("the text limit must be 100–64000")
	}
	if _, err := messageWindow(s.Scope.Messages); err != nil {
		return err
	}
	for _, p := range s.Scope.MessageParts {
		if !slices.Contains([]string{"text", "tool_calls", "tool_results", "images"}, p) {
			return i18n.Errorf("message part %q is invalid (text / tool_calls / tool_results / images)", p)
		}
	}
	if !slices.Contains([]string{"", "none", "names", "specs"}, s.Scope.Tools) {
		return i18n.Errorf("the tool scope must be none / names / specs")
	}
	return s.Frequency.Validate()
}

// Frequency thins out the per-model-call hooks (§7.1): every (default),
// first (the run's first model call only), every_n (calls 1, 1+n, 1+2n…).
// Whether a call is due depends on the call number only, so a replay
// decides alike.
type Frequency struct {
	Mode string `json:"mode,omitempty"`
	N    int    `json:"n,omitempty"`
}

// Validate checks the frequency.
func (f Frequency) Validate() error {
	switch f.Mode {
	case "", "every", "first":
	case "every_n":
		if f.N < 2 || f.N > 50 {
			return i18n.Errorf("every_n: n must be 2–50")
		}
	default:
		return i18n.Errorf("frequency %q is invalid (every / first / every_n)", f.Mode)
	}
	return nil
}

// Due reports whether model call turn (1-based) is called.
func (f Frequency) Due(turn int) bool {
	switch f.Mode {
	case "first":
		return turn <= 1
	case "every_n":
		return f.N <= 1 || (turn-1)%f.N == 0
	}
	return true
}

// rate is the share of calls made (for comparing frequencies).
func (f Frequency) rate() float64 {
	switch f.Mode {
	case "first":
		return 0
	case "every_n":
		if f.N > 1 {
			return 1 / float64(f.N)
		}
	}
	return 1
}

// Sparser returns the sparser of a registration's frequency and an
// agent's override: an agent may call less often, never more.
func Sparser(registered, override Frequency) Frequency {
	if override.Validate() != nil || override.rate() >= registered.rate() {
		return registered
	}
	return override
}

// messageWindow parses DataScope.Messages; -1 = all, 0 = none, -2 =
// last_user, -3 = last_turn, n = the last n messages.
func messageWindow(s string) (int, error) {
	switch s {
	case "", "none":
		return 0, nil
	case "all":
		return -1, nil
	case "last_user":
		return -2, nil
	case "last_turn":
		return -3, nil
	}
	if rest, ok := strings.CutPrefix(s, "window:"); ok {
		var n int
		if _, err := fmt.Sscanf(rest, "%d", &n); err == nil && n >= 1 && n <= 200 && fmt.Sprint(n) == rest {
			return n, nil
		}
	}
	return 0, i18n.Errorf("message scope %q is invalid (none / last_user / last_turn / window:<1–200> / all)", s)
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
	// Observe, when set, is told about every exchange that called out or
	// was refused by the open breaker (err = ErrBreakerOpen); reused
	// responses are not reported.
	Observe func(hook string, took time.Duration, err error)
	// Deferred, when set, receives a failed after_agent request (a
	// notification: nothing waits for it) so the host can retry it later
	// under the same delivery id.
	Deferred func(req *Request, err error)
}

func (m *Middleware) Name() string                  { return m.Spec.ID }
func (m *Middleware) FailMode() agentkit.FailMode   { return m.Spec.Fail }
func (m *Middleware) Placement() agentkit.Placement { return m.Spec.Place }
func (m *Middleware) MarshalJSON() ([]byte, error)  { return json.Marshal(m.Spec) }
func (m *Middleware) hooked(hook string) bool       { return slices.Contains(m.Spec.Hooks, hook) }

// Hooks lists the declared hooks: the other hook
// methods are no-ops, so the engine neither reports nor gates on them.
func (m *Middleware) Hooks() []string { return slices.Clone(m.Spec.Hooks) }
func (m *Middleware) closed(guard bool) bool {
	if m.Spec.Fail == agentkit.FailDefault {
		return guard
	}
	return m.Spec.Fail == agentkit.FailClosed
}

// ——— the exchange ———

// ErrBreakerOpen is the failure while the circuit breaker is open.
var ErrBreakerOpen = i18n.Errorf("circuit open: too many consecutive failures, calls paused")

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
// to the hook's decision struct). It returns the service's note. With a
// state (model hooks), a response already recorded for the same delivery
// is reused instead of calling again, and a new one is recorded; the
// record commits with the turn.
func (m *Middleware) exchange(ctx context.Context, hook string, run RunRef, key string, data map[string]any, dec any, cache *[]recorded) (string, time.Duration, error) {
	if m.Call == nil {
		return "", 0, i18n.Errorf("no call configured")
	}
	delivery := Delivery(m.Spec, hook, run.RunID, key, data)
	if body, ok := recall(cache, delivery); ok {
		err := decode(body, dec)
		return noteOf(body, err), 0, err
	}
	req := &Request{Protocol: Protocol, Hook: hook, Delivery: delivery,
		Middleware: MiddlewareRef{m.Spec.ID, m.Spec.Revision}, Agent: AgentRef{m.Agent, m.AgentVersion}, Run: run,
		Config: m.Config, Data: data, Simulation: m.Simulation}
	if m.Breaker != nil && !m.Breaker.Allow() {
		m.observe(hook, 0, ErrBreakerOpen)
		m.deferFailed(req, ErrBreakerOpen)
		return "", 0, ErrBreakerOpen
	}
	timeout := m.Spec.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	if raw, _ := json.Marshal(req); len(raw) > MaxRequest {
		return "", 0, i18n.Errorf("the request is larger than 256 KiB: narrow the data scope (message window or text limit)")
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	start := time.Now()
	body, err := m.Call(cctx, req)
	took := time.Since(start)
	if err == nil {
		err = decode(body, dec)
	}
	if m.Breaker != nil {
		m.Breaker.Record(err == nil)
	}
	m.observe(hook, took, err)
	if err == nil {
		record(cache, delivery, body)
	} else {
		m.deferFailed(req, err)
	}
	return noteOf(body, err), took, err
}

func (m *Middleware) deferFailed(req *Request, err error) {
	if m.Deferred != nil && !m.Simulation && req.Hook == HookAfterAgent {
		m.Deferred(req, err)
	}
}

func (m *Middleware) observe(hook string, took time.Duration, err error) {
	if m.Observe != nil && !m.Simulation {
		m.Observe(hook, took, err)
	}
}

func noteOf(body []byte, err error) string {
	if err != nil {
		return ""
	}
	var env envelope
	_ = json.Unmarshal(body, &env)
	return clip.Runes(env.Note, MaxNote)
}

// recorded is one remembered response.
type recorded struct {
	Delivery string          `json:"delivery"`
	Body     json.RawMessage `json:"body"`
}

const (
	maxRecorded      = 8
	maxRecordedBytes = 48 << 10
)

func recall(cache *[]recorded, delivery string) ([]byte, bool) {
	if cache == nil {
		return nil, false
	}
	for _, r := range *cache {
		if r.Delivery == delivery {
			return r.Body, true
		}
	}
	return nil, false
}

// record keeps the newest responses within the size limits; a response too
// large to keep is simply not reused.
func record(cache *[]recorded, delivery string, body []byte) {
	if cache == nil || len(body) > maxRecordedBytes {
		return
	}
	*cache = mergeRecorded(*cache, []recorded{{Delivery: delivery, Body: json.RawMessage(body)}})
}

func mergeRecorded(cur, upd []recorded) []recorded {
	out := make([]recorded, 0, len(cur)+len(upd))
	out = append(out, cur...)
	for _, u := range upd {
		if len(u.Body) > maxRecordedBytes {
			continue
		}
		out = slices.DeleteFunc(out, func(r recorded) bool { return r.Delivery == u.Delivery })
		out = append(out, u)
	}
	for len(out) > maxRecorded || size(out) > maxRecordedBytes {
		out = out[1:]
	}
	return out
}

func size(list []recorded) int {
	n := 0
	for _, r := range list {
		n += len(r.Body) + len(r.Delivery) + 32
	}
	return n
}

// decode validates the envelope and the decision strictly: unknown
// fields anywhere are a failure, so a decision this version does not
// understand never passes as "no change".
func decode(body []byte, dec any) error {
	if len(body) > MaxResponse {
		return i18n.Errorf("the response is larger than 64 KiB")
	}
	var env envelope
	d := json.NewDecoder(bytes.NewReader(body))
	d.DisallowUnknownFields()
	if err := d.Decode(&env); err != nil {
		return i18n.Errorf("the response is not a valid protocol envelope: %v", err)
	}
	if env.Protocol != Protocol {
		return i18n.Errorf("the response protocol %q does not match the request (want %s)", env.Protocol, Protocol)
	}
	if len(bytes.TrimSpace(env.Decision)) == 0 || string(bytes.TrimSpace(env.Decision)) == "null" {
		return nil
	}
	dd := json.NewDecoder(bytes.NewReader(env.Decision))
	dd.DisallowUnknownFields()
	if err := dd.Decode(dec); err != nil {
		return i18n.Errorf("the decision is invalid or has fields this hook does not allow: %v", err)
	}
	return nil
}

// text applies the scope's truncation and reports whether it cut.
func (m *Middleware) text(s string) (string, bool) {
	n := m.Spec.Scope.MaxChars
	if n <= 0 {
		n = DefaultMaxChar
	}
	out := clip.Runes(s, n)
	return out, out != s
}

// ——— hooks ———

type guardDecision struct {
	Verdict string `json:"verdict,omitempty"` // allow | ask | deny
	Reason  string `json:"reason,omitempty"`
}

func (m *Middleware) toolData(c *ToolCall) map[string]any {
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
func (m *Middleware) BeforeToolCall(ctx context.Context, c *ToolCall) hooks.PreOutcome {
	if !m.hooked(HookBeforeToolCall) {
		return hooks.PreOutcome{}
	}
	var dec guardDecision
	note, took, err := m.exchange(ctx, HookBeforeToolCall, RunRef{c.RunID, c.TaskID}, c.CallID, m.toolData(c), &dec, nil)
	if err == nil {
		switch dec.Verdict {
		case "", "allow", "ask", "deny":
		default:
			err = i18n.Errorf("verdict %q is invalid (allow / ask / deny)", dec.Verdict)
		}
	}
	if err != nil {
		out := hooks.PreOutcome{}
		decision := ""
		if m.closed(true) {
			out.Decision, out.Reason, decision = hooks.DecDeny, i18n.Sprintf("external middleware %s is unavailable (%s): failing closed", m.Spec.ID, err.Error()), "deny"
		}
		out.Traces = []hooks.Trace{m.trace(hooks.EventPreToolUse, took, decision, note, err)}
		return out
	}
	out := hooks.PreOutcome{Reason: clip.Runes(dec.Reason, 1024)}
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
func (m *Middleware) AfterToolCall(ctx context.Context, c *ToolCall, text string, isErr bool) hooks.PostOutcome {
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
	note, took, err := m.exchange(ctx, HookAfterToolCall, RunRef{c.RunID, c.TaskID}, c.CallID, data, &dec, nil)
	if err != nil {
		out := hooks.PostOutcome{Traces: []hooks.Trace{m.trace(hooks.EventPostToolUse, took, "", note, err)}}
		if m.closed(true) {
			withheld := i18n.Sprintf("[result withheld: external middleware %s is unavailable]", m.Spec.ID)
			out.Text, out.IsError = &withheld, true
		}
		return out
	}
	out := hooks.PostOutcome{Text: dec.Text, Append: clip.Runes(dec.Append, 4000), IsError: dec.IsError,
		Traces: []hooks.Trace{m.trace(hooks.EventPostToolUse, took, "", note, nil)}}
	if out.Text != nil {
		t := clip.Runes(*out.Text, 256<<10)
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
	_, _, err := m.exchange(ctx, HookAfterAgent, RunRef{r.RunID, r.TaskID}, "", data, &none, nil)
	return err
}

// Requires: an after_agent notification sends data out on its own.
func (m *Middleware) Requires() []agentkit.Permission {
	if m.hooked(HookAfterAgent) {
		return []agentkit.Permission{agentkit.PermNetwork}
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
	// OnTrip, when set, is called each time the breaker opens.
	OnTrip func()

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
	trip := false
	if ok {
		b.fails, b.tripped = 0, false
	} else {
		b.fails++
		if b.tripped || b.fails >= b.Threshold {
			b.openUntil, b.fails, b.tripped, trip = b.now().Add(b.Cooldown), 0, true, true
		}
	}
	onTrip := b.OnTrip
	b.mu.Unlock()
	if trip && onTrip != nil {
		onTrip()
	}
}

// Open reports whether the breaker is open now.
func (b *Breaker) Open() bool { return !b.Allow() }
