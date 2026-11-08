// Package mwtest checks the durability contract of runtime middleware —
// the rules that keep a crashed and recovered run equivalent to an
// uninterrupted one (see runtime.Middleware):
//
//   - Deterministic preparation: the system-prompt, before_agent and
//     before_model hooks, run twice on the same history and state, must
//     prepare the same request, end, replace (CallTools) or route the call the same way, record
//     the same notes and make the same state writes. A recovered turn
//     re-runs them; only the result of the second run is ever sent.
//   - Converging history edits: a proposed runtime.HistoryEdit, once
//     applied, must not be proposed again on the resulting history.
//   - Request-only edits: those hooks edit the request, never the stored
//     history. The engine hands them messages whose blocks share memory
//     with the history it read, so an in-place edit of a message's
//     content would leak into it; the check catches that.
//   - Deterministic replies: after_model, run twice on the same reply and
//     state, must edit it the same way, send it back the same way and
//     record the same notes and writes.
//   - Deterministic tool decisions: prepare_tool_call and
//     before_tool_call, run twice on the same call, must rewrite and
//     decide the same way, and never edit the proposed input in place.
//
// Use it for every middleware you ship, the way store/storetest is used
// for stores:
//
//	func TestContract(t *testing.T) {
//		mwtest.Check(t, []runtime.Middleware{mine{}}, mwtest.DefaultCases()...)
//	}
package mwtest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// Case is one prepared model call.
type Case struct {
	Name string
	// Request is the request as the engine built it (history included).
	Request *model.Request
	// Turn is the 1-based model call; 1 also runs before_agent.
	Turn int
	// Definition and Model describe the run (Model may be nil; Caps then
	// comes from Capabilities).
	Definition   agent.Definition
	Model        model.Model
	Capabilities model.Capabilities
	// State seeds the middleware state (earlier writes, in order).
	State []runtime.StateWrite
	// Reply is the model reply after_model sees (default: DefaultReply).
	Reply *schema.Message
	// ToolCalls are proposed calls for the tool hooks (default:
	// DefaultToolCalls).
	ToolCalls []ToolCase
}

// ToolCase is one proposed tool call.
type ToolCase struct {
	Name   string
	Effect string // tool effect class (read_only, workspace_write, exec, ...)
	Input  json.RawMessage
}

// DefaultReply is a reply with text the output guards usually care about.
func DefaultReply() *schema.Message {
	return &schema.Message{ID: "msg_mwtest", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
		Content: []schema.Block{{Type: schema.BlockText, Text: "已为你查询：订单 A1024 明天送达，联系电话 13800138000，内部代号 ORION。"}}}
}

// DefaultToolCalls are a read, a write and a command.
func DefaultToolCalls() []ToolCase {
	return []ToolCase{
		{Name: "read_file", Effect: "read_only", Input: json.RawMessage(`{"path":"README.md"}`)},
		{Name: "write_file", Effect: "workspace_write", Input: json.RawMessage(`{"path":"notes.txt","content":"` + strings.Repeat("x", 3000) + `"}`)},
		{Name: "bash", Effect: "exec", Input: json.RawMessage(`{"command":"rm -rf build && make test"}`)},
	}
}

// result is everything a preparation produced, in comparable form.
type result struct {
	Request  json.RawMessage
	Finish   *string
	Calls    []runtime.PlannedCall
	UseModel string
	Failed   bool
	Notes    []runtime.MiddlewareNote
	Writes   []runtime.StateWrite
	Edit     *runtime.HistoryEdit
}

func prepare(mws []runtime.Middleware, c Case, req *model.Request) result {
	turn := c.Turn
	if turn <= 0 {
		turn = 1
	}
	caps := c.Capabilities
	if c.Model != nil {
		caps = c.Model.Capabilities()
	}
	mc := &runtime.ModelCall{Scope: "mwtest", TaskID: "task_mwtest", RunID: "run_mwtest", Turn: turn, Definition: c.Definition,
		Model: c.Model, Capabilities: caps, Request: req, State: runtime.NewState(c.State...)}
	mc.SetHistory(historyOf(req.Messages))
	out := runtime.RunBeforeModel(context.Background(), mws, mc, turn == 1)
	raw, _ := json.Marshal(mc.Request)
	return result{Request: raw, Finish: out.Finish, Calls: out.Calls, UseModel: out.UseModel, Failed: out.Err != nil, Notes: out.Notes,
		Writes: mc.State.PendingWrites(), Edit: out.HistoryEdit}
}

// historyOf numbers messages as stored history (seq 1..n).
func historyOf(msgs []schema.Message) []runtime.HistoryMessage {
	h := make([]runtime.HistoryMessage, len(msgs))
	for i, m := range msgs {
		h[i] = runtime.HistoryMessage{Seq: int64(i + 1), Message: m}
	}
	return h
}

// applyEdit is the history after the engine commits ed (seq 1..n).
func applyEdit(msgs []schema.Message, ed runtime.HistoryEdit) ([]schema.Message, error) {
	cut := int(ed.ThroughSeq) - 1
	if cut < 0 || cut >= len(msgs) {
		return nil, fmt.Errorf("mwtest: the proposed history edit folds through seq %d, which is not in the history (1..%d)", ed.ThroughSeq, len(msgs))
	}
	if ed.Summary == "" {
		return nil, fmt.Errorf("mwtest: the proposed history edit has an empty summary")
	}
	out := []schema.Message{text(schema.RoleUser, ed.Summary)}
	out = append(out, msgs[cut+1:]...)
	if len(out) > 1 && out[1].Role == schema.RoleUser {
		return nil, fmt.Errorf("mwtest: the proposed history edit keeps a tail starting with a user message (seq %d) — the engine would reject it", ed.ThroughSeq+1)
	}
	return out, nil
}

// clone deep-copies a request.
func clone(t testing.TB, req *model.Request) *model.Request {
	t.Helper()
	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("mwtest: request does not encode: %v", err)
	}
	var out model.Request
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("mwtest: request does not decode: %v", err)
	}
	return &out
}

// engineView is the request as the engine hands it to the hooks: a fresh
// Messages slice whose messages share their blocks with history.
func engineView(r *model.Request, history []schema.Message) *model.Request {
	v := *r
	v.Messages = append([]schema.Message(nil), history...)
	v.Tools = append([]model.ToolDef(nil), r.Tools...)
	return &v
}

// Check runs the contract over cases (each in its own subtest).
func Check(t *testing.T, mws []runtime.Middleware, cases ...Case) {
	t.Helper()
	if len(cases) == 0 {
		cases = DefaultCases()
	}
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			if err := CheckCase(t, mws, c); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// CheckCase runs the contract for one case and reports the first breach.
func CheckCase(t testing.TB, mws []runtime.Middleware, c Case) error {
	t.Helper()
	if c.Request == nil {
		return fmt.Errorf("mwtest: case %q has no request", c.Name)
	}
	pristine, _ := json.Marshal(c.Request.Messages)

	history1 := clone(t, c.Request).Messages
	first := prepare(mws, c, engineView(c.Request, history1))
	if after, _ := json.Marshal(history1); !bytes.Equal(after, pristine) {
		return fmt.Errorf("mwtest: the hooks edited the stored history in place (copy a message before changing its content):\n%s", diff(pristine, after))
	}
	history2 := clone(t, c.Request).Messages
	second := prepare(mws, c, engineView(c.Request, history2))

	if !bytes.Equal(first.Request, second.Request) {
		return fmt.Errorf("mwtest: the same history prepared two different requests (before_model must be derived from the request, history and state only):\n%s", diff(first.Request, second.Request))
	}
	type decision struct {
		F *string
		C []runtime.PlannedCall
		U string
		X bool
		E *runtime.HistoryEdit
	}
	a, b := mustJSON(decision{first.Finish, first.Calls, first.UseModel, first.Failed, first.Edit}), mustJSON(decision{second.Finish, second.Calls, second.UseModel, second.Failed, second.Edit})
	if !bytes.Equal(a, b) {
		return fmt.Errorf("mwtest: finish / tool calls / routing / failure / history edit differ between two preparations: %s vs %s", a, b)
	}
	if na, nb := mustJSON(timingFree(first.Notes)), mustJSON(timingFree(second.Notes)); !bytes.Equal(na, nb) {
		return fmt.Errorf("mwtest: notes differ between two preparations:\n%s", diff(na, nb))
	}
	if wa, wb := mustJSON(first.Writes), mustJSON(second.Writes); !bytes.Equal(wa, wb) {
		return fmt.Errorf("mwtest: state writes differ between two preparations:\n%s", diff(wa, wb))
	}
	if err := checkReply(mws, c); err != nil {
		return err
	}
	if err := checkTools(mws, c); err != nil {
		return err
	}
	// Convergence: once the proposed fold is committed, the turn is
	// prepared again on the new history — it must not propose again.
	if first.Edit != nil {
		folded, err := applyEdit(clone(t, c.Request).Messages, *first.Edit)
		if err != nil {
			return err
		}
		r := clone(t, c.Request)
		r.Messages = folded
		if again := prepare(mws, c, r); again.Edit != nil {
			return fmt.Errorf("mwtest: the hooks propose another history edit on the history their own edit produced (through seq %d) — the engine allows one per turn, derive the proposal from something the fold removes", again.Edit.ThroughSeq)
		}
	}
	return nil
}

func modelCall(c Case, req *model.Request) *runtime.ModelCall {
	turn := c.Turn
	if turn <= 0 {
		turn = 1
	}
	caps := c.Capabilities
	if c.Model != nil {
		caps = c.Model.Capabilities()
	}
	mc := &runtime.ModelCall{Scope: "mwtest", TaskID: "task_mwtest", RunID: "run_mwtest", Turn: turn, Definition: c.Definition,
		Model: c.Model, Capabilities: caps, Request: req, State: runtime.NewState(c.State...)}
	mc.SetHistory(historyOf(req.Messages))
	return mc
}

// checkReply runs after_model twice on copies of the same reply.
func checkReply(mws []runtime.Middleware, c Case) error {
	reply := c.Reply
	if reply == nil {
		reply = DefaultReply()
	}
	run := func() []byte {
		var msg schema.Message
		_ = json.Unmarshal(mustJSON(reply), &msg)
		mc := modelCall(c, cloneReq(c.Request))
		out := runtime.RunAfterModel(context.Background(), mws, mc, &msg)
		return mustJSON(struct {
			Msg    schema.Message
			Retry  *string
			Failed bool
			Notes  []runtime.MiddlewareNote
			Writes []runtime.StateWrite
		}{msg, out.Retry, out.Err != nil, out.Notes, mc.State.PendingWrites()})
	}
	if a, b := run(), run(); !bytes.Equal(a, b) {
		return fmt.Errorf("mwtest: after_model handled the same reply differently (it must depend on the reply, request, history and state only):\n%s", diff(a, b))
	}
	return nil
}

// checkTools runs prepare_tool_call and before_tool_call twice per call.
func checkTools(mws []runtime.Middleware, c Case) error {
	calls := c.ToolCalls
	if calls == nil {
		calls = DefaultToolCalls()
	}
	for i, tc := range calls {
		run := func() ([]byte, error) {
			input := append(json.RawMessage(nil), tc.Input...)
			call := &runtime.ToolCall{Scope: "mwtest", TaskID: "task_mwtest", RunID: "run_mwtest", CallID: fmt.Sprintf("call_mwtest_%d", i),
				Spec: tool.Spec{Name: tc.Name, Effect: tool.Effect(tc.Effect)}, Input: input, State: runtime.NewState(c.State...)}
			var outs []any
			for _, m := range mws {
				h, ok := runtime.Unwrap(m).(runtime.PrepareToolCallHook)
				if !ok {
					continue
				}
				out, err := h.PrepareToolCall(context.Background(), call)
				if !bytes.Equal(input, tc.Input) {
					return nil, fmt.Errorf("mwtest: %s edited the proposed %s input in place (return a rewritten input instead)", m.Name(), tc.Name)
				}
				outs = append(outs, string(out), err != nil)
				if err == nil && out != nil {
					call.Input = out
				}
			}
			for _, m := range mws {
				h, ok := runtime.Unwrap(m).(runtime.BeforeToolCallHook)
				if !ok {
					continue
				}
				o := h.BeforeToolCall(context.Background(), call)
				outs = append(outs, int(o.Decision), o.Reason)
			}
			return mustJSON(outs), nil
		}
		a, err := run()
		if err != nil {
			return err
		}
		b, err := run()
		if err != nil {
			return err
		}
		if !bytes.Equal(a, b) {
			return fmt.Errorf("mwtest: the tool hooks decided the same %s call differently:\n%s", tc.Name, diff(a, b))
		}
	}
	return nil
}

// cloneReq deep-copies a request without a testing.TB.
func cloneReq(req *model.Request) *model.Request {
	var out model.Request
	_ = json.Unmarshal(mustJSON(req), &out)
	return &out
}

func mustJSON(v any) []byte {
	raw, _ := json.Marshal(v)
	return raw
}

// diff shows where two encodings start to differ.
func diff(a, b []byte) string {
	i := 0
	for i < len(a) && i < len(b) && a[i] == b[i] {
		i++
	}
	from := max(0, i-80)
	clip := func(x []byte) string {
		return strings.TrimSpace(string(x[min(from, len(x)):min(i+120, len(x))]))
	}
	return fmt.Sprintf("  first:  …%s…\n  second: …%s…", clip(a), clip(b))
}

// ——— default cases ———

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func text(role schema.Role, s string) schema.Message {
	return schema.Message{Role: role, CreatedAt: epoch, Content: []schema.Block{{Type: schema.BlockText, Text: s}}}
}

func toolRound(i int, name, input, output string) []schema.Message {
	id := fmt.Sprintf("call_%d", i)
	return []schema.Message{
		{Role: schema.RoleAssistant, CreatedAt: epoch, StopReason: schema.StopToolUse,
			Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: id, ToolName: name, Input: json.RawMessage(input)}}},
		{Role: schema.RoleUser, CreatedAt: epoch,
			Content: []schema.Block{{Type: schema.BlockToolResult, ToolCallID: id, Content: []schema.Block{{Type: schema.BlockText, Text: output}}}}},
	}
}

func tools(names ...string) []model.ToolDef {
	out := make([]model.ToolDef, len(names))
	for i, n := range names {
		out[i] = model.ToolDef{Name: n, Description: "the " + n + " tool", InputSchema: json.RawMessage(`{"type":"object"}`)}
	}
	return out
}

// DefaultCases covers the shapes built-in middleware react to: a first
// turn, a long tool-heavy history with large inputs and outputs, an image
// on a text-only model, a many-tools request, and a history after a
// compact_conversation call.
func DefaultCases() []Case {
	def := agent.Definition{Name: "mwtest", Model: "fake", Instructions: "You are a test agent."}
	first := &model.Request{System: "SYS", Tools: tools("read_file", "bash"), Messages: []schema.Message{text(schema.RoleUser, "hi, what is in the repo?")}}

	long := &model.Request{System: "SYS", Tools: tools("read_file", "bash", "grep"), Messages: []schema.Message{text(schema.RoleUser, "refactor the parser")}}
	big := strings.Repeat("line of tool output that takes context space\n", 1500)
	for i := 0; i < 12; i++ {
		long.Messages = append(long.Messages, toolRound(i, "read_file",
			fmt.Sprintf(`{"path":"src/f%d.go","content":%q}`, i, strings.Repeat("x", 3000)), big)...)
	}
	long.Messages = append(long.Messages, text(schema.RoleAssistant, "done reading"), text(schema.RoleUser, "continue"))

	img := &model.Request{System: "SYS", Messages: []schema.Message{{Role: schema.RoleUser, CreatedAt: epoch, Content: []schema.Block{
		{Type: schema.BlockText, Text: "what is in this picture?"},
		{Type: schema.BlockImage, MediaType: "image/png", Data: []byte{0x89, 'P', 'N', 'G'}},
	}}}}

	var many []string
	for i := 0; i < 60; i++ {
		many = append(many, fmt.Sprintf("api__crm__op%02d", i))
	}
	manyTools := &model.Request{System: "SYS", Tools: tools(many...), Messages: []schema.Message{text(schema.RoleUser, "find the customer named Ada")}}

	compacted := &model.Request{System: "SYS", Tools: tools("read_file", "compact_conversation"), Messages: []schema.Message{text(schema.RoleUser, "audit the service")}}
	compacted.Messages = append(compacted.Messages, toolRound(0, "read_file", `{"path":"a.go"}`, "package a")...)
	compacted.Messages = append(compacted.Messages, toolRound(1, "compact_conversation", `{"summary":"read a.go"}`,
		"[conversation_compacted]: read a.go; next: b.go")...)
	compacted.Messages = append(compacted.Messages, toolRound(2, "read_file", `{"path":"b.go"}`, "package b")...)

	return []Case{
		{Name: "after_self_compaction", Request: compacted, Turn: 4, Definition: def, Capabilities: model.Capabilities{MaxContext: 200000, Tools: true}},
		{Name: "first_turn", Request: first, Turn: 1, Definition: def, Capabilities: model.Capabilities{MaxContext: 200000, Tools: true}},
		{Name: "long_tool_history", Request: long, Turn: 13, Definition: def, Capabilities: model.Capabilities{MaxContext: 200000, Tools: true}},
		{Name: "image_on_text_model", Request: img, Turn: 1, Definition: def, Capabilities: model.Capabilities{MaxContext: 32000}},
		{Name: "many_tools", Request: manyTools, Turn: 2, Definition: def, Capabilities: model.Capabilities{MaxContext: 200000, Tools: true}},
	}
}

// msTiming matches measured durations in notes ("外部调用 12 ms"): wall
// time is not part of a middleware's decision, so it is not compared.
var msTiming = regexp.MustCompile(`\d+ ms`)

func timingFree(ns []runtime.MiddlewareNote) []runtime.MiddlewareNote {
	out := make([]runtime.MiddlewareNote, len(ns))
	for i, n := range ns {
		n.Note = msTiming.ReplaceAllString(n.Note, "N ms")
		out[i] = n
	}
	return out
}
