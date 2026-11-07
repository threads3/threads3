// Package mwtest is the contract suite for agentkit middleware. A hook
// runs again when a thread recovers or an interrupt is resumed, so it must
// be deterministic: the same state gives the same writes, jump, request
// and reply. Hooks must not edit their inputs in place either (state
// snapshots and requests share message blocks with the stored thread).
//
//	func TestMine(t *testing.T) { mwtest.Check(t, mine, mwtest.DefaultCases()...) }
package mwtest

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// Case is one situation to run the hooks in.
type Case struct {
	Name string
	// Messages is the conversation before the hook.
	Messages []schema.Message
	// Writes adds other channels to the state (the middleware's own).
	Writes []kernel.Write
	// Context is the run-time context (Runtime.Context).
	Context any
	// Reply is the model reply after_model sees and wrap_model_call's
	// next returns (default: a short text reply).
	Reply *schema.Message
	// ToolUse is the call wrap_tool_call wraps (default: the first pending
	// tool_use of Messages, else a "lookup" call).
	ToolUse *agentkit.ToolUse
	// Tools are offered to wrap_model_call (default: none).
	Tools []tool.Tool
}

// DefaultCases covers a first turn, a turn after tool results and a long
// conversation.
func DefaultCases() []Case {
	user := func(s string) schema.Message { m := agentkit.UserText(s); m.ID = "u-" + s; return m }
	call := schema.Message{ID: "a-1", Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{
		{Type: schema.BlockText, Text: "let me look"},
		{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "lookup", Input: json.RawMessage(`{"q":"weather","email":"a@b.example"}`)}}}
	result := schema.Message{ID: "r-1", Role: schema.RoleUser, Content: []schema.Block{
		{Type: schema.BlockToolResult, ToolCallID: "c1", ToolName: "lookup", Content: []schema.Block{{Type: schema.BlockText, Text: "sunny, call 555-0100"}}}}}
	var long []schema.Message
	for i := range 30 {
		long = append(long, user("question "+string(rune('a'+i%26))), schema.Message{ID: "a-l" + string(rune('a'+i%26)) + string(rune('0'+i/26)),
			Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: "answer"}}})
	}
	long = append(long, user("last"))
	return []Case{
		{Name: "first turn", Messages: []schema.Message{user("hello, my email is me@example.com")}},
		{Name: "after tool result", Messages: []schema.Message{user("weather?"), call, result}},
		{Name: "pending tool call", Messages: []schema.Message{user("weather?"), call}},
		{Name: "long conversation", Messages: long},
	}
}

// Check runs every hook mw takes part in on each case twice and compares.
func Check(t *testing.T, mw agentkit.Middleware, cases ...Case) {
	t.Helper()
	if len(cases) == 0 {
		cases = DefaultCases()
	}
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) { checkCase(t, mw, c) })
	}
}

// Problems runs the same checks and returns what failed instead of
// reporting to a test (for tooling and the suite's own tests).
func Problems(mw agentkit.Middleware, cases ...Case) []string {
	if len(cases) == 0 {
		cases = DefaultCases()
	}
	r := &recorder{}
	for _, c := range cases {
		checkCase(r, mw, c)
	}
	return r.problems
}

// reporter is the part of testing.TB the checks use.
type reporter interface {
	Helper()
	Error(args ...any)
	Errorf(format string, args ...any)
	Fatalf(format string, args ...any)
}

type recorder struct{ problems []string }

func (r *recorder) Helper()           {}
func (r *recorder) Error(args ...any) { r.problems = append(r.problems, fmt.Sprint(args...)) }
func (r *recorder) Errorf(f string, args ...any) {
	r.problems = append(r.problems, fmt.Sprintf(f, args...))
}
func (r *recorder) Fatalf(f string, args ...any) { r.Errorf(f, args...) }

func takes(mw agentkit.Middleware, hook string) bool {
	if hl, ok := mw.(agentkit.HookLister); ok {
		for _, h := range hl.Hooks() {
			if h == hook {
				return true
			}
		}
		return false
	}
	return true
}

func state(c Case, extra ...schema.Message) kernel.State {
	msgs := append(append([]schema.Message(nil), c.Messages...), extra...)
	return kernel.State{}.With(append([]kernel.Write{agentkit.Messages.Set(msgs)}, c.Writes...)...)
}

func enc(t reporter, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	return string(raw)
}

type nodeHook struct {
	hook  string
	fn    func(context.Context, *agentkit.Context) error
	state kernel.State
}

type nodeOut struct {
	Writes []kernel.Write
	Jump   agentkit.Jump
	Err    string
}

func runNode(t reporter, c Case, s kernel.State, fn func(context.Context, *agentkit.Context) error) string {
	t.Helper()
	before := enc(t, agentkit.Messages.Get(s))
	hc := agentkit.NewContext(s, &agentkit.Runtime{Context: c.Context, Thread: "mwtest", Agent: "mwtest"})
	out := nodeOut{}
	if err := fn(context.Background(), hc); err != nil {
		out.Err = err.Error()
	}
	out.Writes, out.Jump = hc.Writes(), hc.Jump()
	if enc(t, agentkit.Messages.Get(s)) != before {
		t.Error("the hook edited the state's messages in place")
	}
	return enc(t, out)
}

func checkCase(t reporter, mw agentkit.Middleware, c Case) {
	reply := c.Reply
	if reply == nil {
		r := agentkit.AssistantText("the answer")
		r.ID = "reply"
		reply = &r
	}
	var nodes []nodeHook
	if h, ok := mw.(agentkit.BeforeAgentHook); ok && takes(mw, "before_agent") {
		nodes = append(nodes, nodeHook{"before_agent", h.BeforeAgent, state(c)})
	}
	if h, ok := mw.(agentkit.BeforeModelHook); ok && takes(mw, "before_model") {
		nodes = append(nodes, nodeHook{"before_model", h.BeforeModel, state(c)})
	}
	if h, ok := mw.(agentkit.AfterModelHook); ok && takes(mw, "after_model") {
		nodes = append(nodes, nodeHook{"after_model", h.AfterModel, state(c, *reply)})
	}
	if h, ok := mw.(agentkit.AfterAgentHook); ok && takes(mw, "after_agent") {
		nodes = append(nodes, nodeHook{"after_agent", h.AfterAgent, state(c, *reply)})
	}
	for _, n := range nodes {
		if a, b := runNode(t, c, n.state, n.fn), runNode(t, c, n.state, n.fn); a != b {
			t.Errorf("%s is not deterministic:\n first: %s\nsecond: %s", n.hook, a, b)
		}
	}
	if h, ok := mw.(agentkit.WrapModelCallHook); ok && takes(mw, "wrap_model_call") {
		a, b := runWrapModel(t, h, c, *reply), runWrapModel(t, h, c, *reply)
		if a != b {
			t.Errorf("wrap_model_call is not deterministic:\n first: %s\nsecond: %s", a, b)
		}
	}
	if h, ok := mw.(agentkit.WrapToolCallHook); ok && takes(mw, "wrap_tool_call") {
		a, b := runWrapTool(t, h, c), runWrapTool(t, h, c)
		if a != b {
			t.Errorf("wrap_tool_call is not deterministic:\n first: %s\nsecond: %s", a, b)
		}
	}
}

// stubModel identifies the model a request was routed to.
type stubModel struct{ name string }

func (m stubModel) Info() model.Info                 { return model.Info{Provider: "mwtest", Model: m.name} }
func (m stubModel) Capabilities() model.Capabilities { return model.Capabilities{MaxContext: 200000} }
func (m stubModel) Stream(context.Context, *model.Request) (model.Stream, error) {
	panic("mwtest: the stub model is not called")
}

type requestView struct {
	Model    string
	System   string
	Messages []schema.Message
	Tools    []string
	Choice   string
	Settings agentkit.ModelSettings
}

func view(r *agentkit.ModelRequest) requestView {
	v := requestView{System: r.System, Messages: r.Messages, Choice: r.ToolChoice, Settings: r.Settings}
	if r.Model != nil {
		v.Model = r.Model.Info().Model
	}
	for _, tl := range r.Tools {
		v.Tools = append(v.Tools, tl.Spec().Name)
	}
	return v
}

func runWrapModel(t reporter, h agentkit.WrapModelCallHook, c Case, reply schema.Message) string {
	t.Helper()
	s := state(c)
	req := &agentkit.ModelRequest{Model: stubModel{"primary"}, System: "You are helpful.", Messages: agentkit.Messages.Get(s),
		Tools: c.Tools, State: s, Runtime: &agentkit.Runtime{Context: c.Context, Thread: "mwtest", Agent: "mwtest"}}
	before := enc(t, view(req))
	var sent []requestView
	next := func(_ context.Context, r *agentkit.ModelRequest) (*agentkit.ModelResponse, error) {
		sent = append(sent, view(r))
		m := reply
		m.Content = append([]schema.Block(nil), reply.Content...)
		return &agentkit.ModelResponse{Message: &m}, nil
	}
	resp, err := h.WrapModelCall(context.Background(), req, next)
	if enc(t, view(req)) != before {
		t.Error("wrap_model_call edited the request in place (copy it: r := *req)")
	}
	out := struct {
		Sent []requestView
		Resp *agentkit.ModelResponse
		Err  string
	}{Sent: sent, Resp: resp}
	if err != nil {
		out.Err = err.Error()
	}
	return enc(t, out)
}

func runWrapTool(t reporter, h agentkit.WrapToolCallHook, c Case) string {
	t.Helper()
	u := agentkit.ToolUse{ID: "c-mwtest", Name: "lookup", Input: json.RawMessage(`{"q":"weather"}`)}
	if c.ToolUse != nil {
		u = *c.ToolUse
	} else if p := agentkit.PendingToolUses(c.Messages); len(p) > 0 {
		u = p[0]
	}
	s := state(c)
	call := &agentkit.ToolCall{ID: u.ID, Name: u.Name, Input: append(json.RawMessage(nil), u.Input...), State: s,
		Runtime: &agentkit.Runtime{Context: c.Context, Thread: "mwtest", Agent: "mwtest"}}
	before := string(call.Input)
	var ran []string
	next := func(_ context.Context, tc *agentkit.ToolCall) (tool.Result, error) {
		ran = append(ran, tc.Name+" "+string(tc.Input))
		return tool.TextResult("tool output for "+tc.Name, false), nil
	}
	res, err := h.WrapToolCall(context.Background(), call, next)
	if string(call.Input) != before {
		t.Error("wrap_tool_call edited the call's input in place (copy the call)")
	}
	out := struct {
		Ran []string
		Res tool.Result
		Err string
	}{Ran: ran, Res: res}
	if err != nil && !kernel.IsInterrupt(err) {
		out.Err = err.Error()
	}
	return enc(t, out)
}
