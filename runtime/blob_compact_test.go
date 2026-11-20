package runtime_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"testing"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/blob"
	"github.com/threads3/framework/instructions"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// TestBlobOffloadRoundTrip: a large tool result is offloaded to the blob
// store before the save transaction; the inline result keeps a head,
// tail and an omission marker with the ref; read_blob pages reproduce
// the exact bytes; cross-task/scope refs are rejected; a continued run
// on the same task reads them.
func TestBlobOffloadRoundTrip(t *testing.T) {
	content := strings.Repeat("A", 30000) + "中文字符" + strings.Repeat("Z", 30000)
	sum := sha256.Sum256([]byte(content))
	ref := "blob:sha256:" + hex.EncodeToString(sum[:])

	st := testStore(t)
	blobs := blob.Open(filepath.Join(t.TempDir(), "blobs"))
	big := funcTool("big", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		return tool.TextResult(content, false), nil
	})
	// One engine serves all three runs (cross-scope, continued-task):
	// separate engines would race to claim each other's queued runs.
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "big", json.RawMessage(`{}`))},
		{Message: toolMsg("c2", "read_blob", json.RawMessage(
			fmt.Sprintf(`{"ref":%q,"offset_bytes":0,"limit_bytes":100}`, ref)))},
		{Message: toolMsg("c3", "read_blob", json.RawMessage(
			fmt.Sprintf(`{"ref":%q,"offset_bytes":59960,"limit_bytes":100}`, ref)))},
		{Message: textMsg("done")},
		// Cross-scope run: attempts to read scope-local's blob.
		{Message: toolMsg("x1", "read_blob", json.RawMessage(
			fmt.Sprintf(`{"ref":%q}`, ref)))},
		{Message: textMsg("done")},
		// Continued run on the same task: reads it again.
		{Message: toolMsg("k1", "read_blob", json.RawMessage(
			fmt.Sprintf(`{"ref":%q,"offset_bytes":0,"limit_bytes":50}`, ref)))},
		{Message: textMsg("done")},
	}})
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fm},
		Tools:  regWith(t, big), Workdir: t.TempDir(),
		Blobs: blobs, Retry: fastRetry(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()

	ref0, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("big"), Input: runtime.TextInput("hi")})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref0.RunID, store.RunSucceeded)

	// The definition gained read_blob automatically.
	run, _ := st.ReadRun(context.Background(), "local", ref0.RunID)
	found := false
	for _, n := range run.Definition.Tools {
		if n == "read_blob" {
			found = true
		}
	}
	if !found {
		t.Fatalf("read_blob not appended to tools: %v", run.Definition.Tools)
	}

	v, _ := e.Get(context.Background(), ref0.RunID)
	var c1, c2, c3 *store.CallRecord
	for i := range v.Calls {
		switch v.Calls[i].CallID {
		case "c1":
			c1 = &v.Calls[i]
		case "c2":
			c2 = &v.Calls[i]
		case "c3":
			c3 = &v.Calls[i]
		}
	}
	if c1 == nil || c1.Result == nil {
		t.Fatalf("c1 missing: %+v", v.Calls)
	}
	inline := c1.Result.Content[0].Text
	marker := fmt.Sprintf("bytes omitted; full output: %s", ref)
	if !strings.Contains(inline, marker) {
		t.Fatalf("no offload marker in inline result:\n%.300s", inline)
	}
	if len(inline) >= len(content) {
		t.Fatal("inline result was not truncated")
	}
	if !strings.HasPrefix(inline, strings.Repeat("A", 100)) {
		t.Fatal("head missing")
	}
	// Full bytes round-trip through the blob store.
	rc, err := blobs.Open(ref)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(rc)
	rc.Close()
	if string(got) != content {
		t.Fatal("blob content mismatch")
	}
	// read_blob pages: head and tail slices.
	if c2 == nil || c2.Result == nil {
		t.Fatal("c2 missing")
	}
	p1 := c2.Result.Content[0].Text
	if !strings.HasPrefix(p1, strings.Repeat("A", 100)) {
		t.Fatalf("page1 wrong: %.50s", p1)
	}
	if c3 == nil || c3.Result == nil {
		t.Fatal("c3 missing")
	}
	p2 := c3.Result.Content[0].Text
	if !strings.HasPrefix(p2, strings.Repeat("Z", 40)) {
		t.Fatalf("page2 wrong: %.50s", p2)
	}
	assertProtocolValid(t, viewMessages(v))

	// A run on a different task/scope cannot read the ref.
	ctxB := runtime.WithScope(waitCtx(t), "scopeB")
	refB, err := e.Submit(ctxB, runtime.SubmitRequest{
		Definition: autoDef("big"), Input: runtime.TextInput("hi")})
	if err != nil {
		t.Fatal(err)
	}
	if v, err := e.WaitTerminal(ctxB, refB.RunID); err != nil {
		t.Fatal(err)
	} else if v.Record.Status != store.RunSucceeded {
		t.Fatalf("scopeB run: %s", v.Record.Status)
	}
	vB, _ := e.Get(ctxB, refB.RunID)
	rb := vB.Calls[0]
	if rb.Result == nil || !rb.Result.IsError ||
		!strings.Contains(rb.Result.Content[0].Text, "not registered") {
		t.Fatalf("cross-scope read_blob should fail: %+v", rb.Result)
	}

	// A continued run on the SAME task can read it.
	ref2, err := e.Submit(context.Background(), runtime.SubmitRequest{
		TaskID:     ref0.TaskID,
		Definition: autoDef("big"), Input: runtime.TextInput("next")})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref2.RunID, store.RunSucceeded)
	v2, _ := e.Get(context.Background(), ref2.RunID)
	if v2.Calls[0].Result == nil || v2.Calls[0].Result.IsError {
		t.Fatalf("continued run should read blob: %+v", v2.Calls[0].Result)
	}
	if !strings.HasPrefix(v2.Calls[0].Result.Content[0].Text, strings.Repeat("A", 50)) {
		t.Fatal("continued run blob content wrong")
	}
}

// TestCompaction e2e: small fake context window triggers compaction;
// the new context keeps verbatim user text + summary + last 2 turns,
// passes the protocol validator, and the next request uses it; every
// model call (incl. compact) records a manifest.
func TestCompaction(t *testing.T) {
	echo := funcTool("echo", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		return tool.TextResult("echoed:"+string(c.Input), false), nil
	})
	st := testStore(t)
	// ~120-char inputs keep each turn ~62 est tokens so the trigger
	// fires exactly after the third turn (W=200).
	pad := strings.Repeat("p", 120)
	mk := func(id string) *schema.Message {
		return toolMsg(id, "echo", json.RawMessage(fmt.Sprintf(`{"x":%q}`, pad)))
	}
	// A thinking block in the pre-tail history must be stripped from
	// the compaction request (it runs without thinking).
	c1 := mk("c1")
	c1.Content = append([]schema.Block{{Type: schema.BlockThinking, Text: "hmm"}}, c1.Content...)
	fm := fake.New(fake.Config{
		Capabilities: model.Capabilities{Tools: true, MaxContext: 200},
		Steps: []fake.Step{
			{Message: c1},
			{Message: mk("c2")},
			{Message: mk("c3")},
			// Compact call (no tools, fixed prompt) → summary text.
			{Message: &schema.Message{
				ID: "m-compact", Role: schema.RoleAssistant,
				Content:    []schema.Block{{Type: schema.BlockText, Text: "SUMMARY-OF-WORK"}},
				StopReason: schema.StopEndTurn,
				Usage:      &schema.Usage{Known: true, InputTokens: 190},
			}},
			{Message: textMsg("final-answer")},
			// Continuation run's first call.
			{Message: textMsg("more")},
		},
	})
	e := newEngine(t, st, fm, regWith(t, echo))

	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("echo"),
		Input:      runtime.TextInput("please do the thing verbatim")})
	if err != nil {
		t.Fatal(err)
	}
	rec := mustTerminal(t, e, ref.RunID, store.RunSucceeded)

	// Events: compacting then compacted.
	var compacted map[string]any
	evs, _ := e.ReadEvents(context.Background(), ref.RunID, 0, 0)
	var kinds []string
	for _, ev := range evs {
		kinds = append(kinds, ev.Type)
		if ev.Type == schema.EventContextCompacted {
			json.Unmarshal(ev.Data, &compacted)
		}
	}
	if compacted == nil {
		t.Fatalf("no context.compacted event: %v", kinds)
	}
	if compacted["summary_message_id"] == "" {
		t.Fatalf("compacted event: %v", compacted)
	}

	// Active context = verbatim user text + summary + last 2 turns.
	v, _ := e.Get(context.Background(), ref.RunID)
	if rec.ContextStartSeq == 0 {
		t.Fatal("context_start_seq not updated")
	}
	var active []schema.Message
	for _, mr := range v.Messages {
		if mr.Seq >= rec.ContextStartSeq {
			active = append(active, mr.Message)
		}
	}
	assertProtocolValid(t, active)
	// 1 user (verbatim+summary) + 2 turns (assistant+result each) + the
	// final assistant answer appended after the compacted context.
	if len(active) != 6 {
		t.Fatalf("active msgs = %d, want 6", len(active))
	}
	first := active[0]
	if first.Role != schema.RoleUser {
		t.Fatalf("first active msg role = %s", first.Role)
	}
	var firstText strings.Builder
	for _, b := range first.Content {
		firstText.WriteString(b.Text)
	}
	if !strings.Contains(firstText.String(), "please do the thing verbatim") {
		t.Fatal("verbatim user text missing")
	}
	if !strings.Contains(firstText.String(), "<summary>") ||
		!strings.Contains(firstText.String(), "SUMMARY-OF-WORK") {
		t.Fatal("summary missing")
	}
	// Tail = last 2 complete turns (c2, c3 calls).
	if active[1].Role != schema.RoleAssistant ||
		active[1].Content[0].ToolCallID != "c2" {
		t.Fatalf("tail wrong: %+v", active[1])
	}
	if active[3].Content[0].ToolCallID != "c3" {
		t.Fatalf("tail wrong: %+v", active[3])
	}

	// The next real model request used the compacted context.
	reqs := fm.Requests()
	if len(reqs) != 5 {
		t.Fatalf("model calls = %d, want 5 (3 turns + compact + final)", len(reqs))
	}
	final := reqs[4].Messages
	if len(final) != 5 {
		t.Fatalf("final request msgs = %d, want 5", len(final))
	}
	assertProtocolValid(t, final)

	// The compact request carried the fixed prompt, no tools, no
	// thinking blocks, and ends with the summarization directive.
	compactReq := reqs[3]
	if !strings.Contains(compactReq.System, "Goal") ||
		len(compactReq.Tools) != 0 ||
		compactReq.MaxOutputTokens != 4096 {
		t.Fatalf("compact request: tools=%d max=%d sys=%.60s",
			len(compactReq.Tools), compactReq.MaxOutputTokens, compactReq.System)
	}
	last := compactReq.Messages[len(compactReq.Messages)-1]
	var lastText strings.Builder
	for _, b := range last.Content {
		lastText.WriteString(b.Text)
	}
	if last.Role != schema.RoleUser ||
		!strings.Contains(lastText.String(), "Produce the summary now") {
		t.Fatalf("compact request last msg lacks directive: %+v", last)
	}
	for _, m := range compactReq.Messages {
		for _, b := range m.Content {
			if b.Type == schema.BlockThinking || b.Type == schema.BlockRedactedThinking {
				t.Fatalf("thinking block leaked into compact request: %+v", m)
			}
		}
	}

	// Manifests: one per call — 4 model + 1 compact.
	mans, err := e.Manifests(context.Background(), ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(mans) != 5 {
		t.Fatalf("manifests = %d, want 5", len(mans))
	}
	var sawCompact bool
	for _, m := range mans {
		if m.Kind == "compact" {
			sawCompact = true
			if m.ActualInputTokens <= 0 {
				t.Fatalf("compact manifest missing actual: %+v", m)
			}
		}
	}
	if !sawCompact {
		t.Fatalf("no compact manifest: %+v", mans)
	}

	// Continuing the task copies only the active context (same engine —
	// separate engines would race to claim the queued run).
	ref2, err := e.Submit(context.Background(), runtime.SubmitRequest{
		TaskID:     ref.TaskID,
		Definition: autoDef("echo"),
		Input:      runtime.TextInput("continue")})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref2.RunID, store.RunSucceeded)
	got := fm.Requests()[5].Messages
	// Active context (5 ctx msgs + the final assistant answer) + the
	// new user input = 7; nothing from the pre-compaction history.
	if len(got) != 7 {
		t.Fatalf("continued run context = %d msgs, want 7 (active only)", len(got))
	}
	assertProtocolValid(t, got)
}

// TestCompactionOverflow: when the compaction call itself fails, the
// run fails with context_overflow rather than looping.
func TestCompactionOverflow(t *testing.T) {
	echo := funcTool("echo", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		return tool.TextResult("r:"+string(c.Input), false), nil
	})
	st := testStore(t)
	fail := schema.Errorf(schema.CodeProviderUnavailable, "down")
	pad := strings.Repeat("p", 120)
	mk := func(id string) *schema.Message {
		return toolMsg(id, "echo", json.RawMessage(fmt.Sprintf(`{"x":%q}`, pad)))
	}
	fm := fake.New(fake.Config{
		Capabilities: model.Capabilities{MaxContext: 200},
		Steps: []fake.Step{
			{Message: mk("c1")},
			{Message: mk("c2")},
			{Message: mk("c3")},
			// Compaction call: fail every attempt.
			{Err: fail}, {Err: fail}, {Err: fail}, {Err: fail},
		},
	})
	e := newEngine(t, st, fm, regWith(t, echo))
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("echo"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	rec := mustTerminal(t, e, ref.RunID, store.RunFailed)
	if rec.Error == nil || rec.Error.Code != schema.CodeContextOverflow {
		t.Fatalf("err = %+v, want context_overflow", rec.Error)
	}
}

// TestCompactionPerAgent: Definition.Compaction moves the trigger per
// agent — the same script compacts under At 0.5 and not under the engine
// default; out-of-range settings are refused at Submit.
func TestCompactionPerAgent(t *testing.T) {
	echo := funcTool("echo", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		return tool.TextResult("echoed:"+string(c.Input), false), nil
	})
	pad := strings.Repeat("p", 120)
	mk := func(id string) *schema.Message {
		return toolMsg(id, "echo", json.RawMessage(fmt.Sprintf(`{"x":%q}`, pad)))
	}
	run := func(c *agent.Compaction) bool {
		// W=356: 45% (the 50% share less the 5% margin) ≈ TestCompaction's
		// 160-token trigger after the third turn; the default 85% never fires
		fm := fake.New(fake.Config{
			Capabilities: model.Capabilities{Tools: true, MaxContext: 356},
			Steps: []fake.Step{
				{Message: mk("c1")}, {Message: mk("c2")}, {Message: mk("c3")},
				{Message: &schema.Message{ID: "m-compact", Role: schema.RoleAssistant,
					Content: []schema.Block{{Type: schema.BlockText, Text: "SUMMARY"}}, StopReason: schema.StopEndTurn}},
				{Message: textMsg("final-answer")},
			},
		})
		e := newEngine(t, testStore(t), fm, regWith(t, echo))
		def := autoDef("echo")
		def.Compaction = c
		ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("please do the thing")})
		if err != nil {
			t.Fatal(err)
		}
		mustTerminal(t, e, ref.RunID, store.RunSucceeded)
		evs, _ := e.ReadEvents(context.Background(), ref.RunID, 0, 0)
		for _, ev := range evs {
			if ev.Type == schema.EventContextCompacted {
				return true
			}
		}
		return false
	}
	if run(nil) {
		t.Fatal("engine default 85% must not compact this context")
	}
	if !run(&agent.Compaction{At: 0.5}) {
		t.Fatal("the agent's 50% share must compact it")
	}

	e := newEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t, echo))
	for _, bad := range []*agent.Compaction{{At: 0.3}, {At: 0.99}, {MaxTokens: 100}} {
		def := autoDef("echo")
		def.Compaction = bad
		if _, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("x")}); err == nil {
			t.Fatalf("accepted compaction %+v", bad)
		}
	}
}

// TestFewTurnsOverflow: fewer than three turns still overflowing fails
// with context_overflow (no compaction loop).
func TestFewTurnsOverflow(t *testing.T) {
	big := funcTool("big", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		return tool.TextResult(strings.Repeat("x", 500), false), nil
	})
	st := testStore(t)
	fm := fake.New(fake.Config{
		Capabilities: model.Capabilities{MaxContext: 60},
		Steps: []fake.Step{
			{Message: toolMsg("c1", "big", json.RawMessage(`{}`))},
		},
	})
	e := newEngine(t, st, fm, regWith(t, big))
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("big"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	rec := mustTerminal(t, e, ref.RunID, store.RunFailed)
	if rec.Error == nil || rec.Error.Code != schema.CodeContextOverflow {
		t.Fatalf("err = %+v, want context_overflow", rec.Error)
	}
}

// TestPolicyAutoEditSandboxedE2E: an exec tool is auto-approved under
// auto-edit when the definition requests a sandbox, but asks without it.
func TestPolicyAutoEditSandboxedE2E(t *testing.T) {
	var ran bool
	execT := funcTool("exec_tool", tool.EffectExec, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		ran = true
		return tool.TextResult("ok", false), nil
	})
	st := testStore(t)

	// Sandboxed: exec is prepared and runs — no approval. One engine
	// serves both runs (two engines would race to claim each other's).
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "exec_tool", json.RawMessage(`{}`))},
		{Message: textMsg("done")},
		{Message: toolMsg("k1", "exec_tool", json.RawMessage(`{}`))},
		{Message: textMsg("done")},
	}})
	e := newEngine(t, st, fm, regWith(t, execT))
	def := agent.Definition{
		Name: "t", Model: "fake", Tools: []string{"exec_tool"},
		Policy:  policy.Config{Mode: policy.ModeAutoEdit},
		Sandbox: "workspace-write",
	}
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: def, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	if !ran {
		t.Fatal("sandboxed exec was not prepared/executed")
	}
	v, _ := e.Get(context.Background(), ref.RunID)
	if len(v.Pending) != 0 {
		t.Fatalf("unexpected approval: %+v", v.Pending)
	}

	// Unsandboxed auto-edit: the same call asks for approval.
	def2 := def
	def2.Sandbox = ""
	ref2, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: def2, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	var v2 runtime.RunView
	waitFor(t, "waiting(approval)", func() bool {
		v2, _ = e.Get(context.Background(), ref2.RunID)
		return v2.Record.Status == store.RunWaiting
	})
	if len(v2.Pending) != 1 {
		t.Fatalf("pending = %+v, want 1 approval", v2.Pending)
	}
}

// TestCompactionPreservesInstructions: project-instruction text blocks
// injected into the first user message are verbatim user text — they
// must survive compaction untouched.
func TestCompactionPreservesInstructions(t *testing.T) {
	echo := funcTool("echo", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		return tool.TextResult("echoed:"+string(c.Input), false), nil
	})
	st := testStore(t)
	pad := strings.Repeat("p", 120)
	mk := func(id string) *schema.Message {
		return toolMsg(id, "echo", json.RawMessage(fmt.Sprintf(`{"x":%q}`, pad)))
	}
	fm := fake.New(fake.Config{
		Capabilities: model.Capabilities{Tools: true, MaxContext: 320},
		Steps: []fake.Step{
			{Message: mk("c1")},
			{Message: mk("c2")},
			{Message: mk("c3")},
			{Message: mk("c4")},
			{Message: textMsg("SUMMARY")},
			{Message: textMsg("final")},
		},
	})
	cfg := runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fm},
		Tools:  regWith(t, echo), Workdir: t.TempDir(), Retry: fastRetry(),
		Instructions: func() ([]instructions.File, error) {
			return []instructions.File{{Path: "AGENTS.md",
				Content: "NEVER BREAK THE BUILD", Digest: "feedface"}}, nil
		},
	}
	e, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("echo"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	rec := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	var first schema.Message
	for _, mr := range v.Messages {
		if mr.Seq == rec.ContextStartSeq {
			first = mr.Message
		}
	}
	var firstText strings.Builder
	for _, b := range first.Content {
		firstText.WriteString(b.Text)
	}
	if !strings.Contains(firstText.String(),
		`<project_instructions path="AGENTS.md" sha256="feedface">`) ||
		!strings.Contains(firstText.String(), "NEVER BREAK THE BUILD") {
		t.Fatalf("instructions not preserved verbatim: %q", firstText.String())
	}
}
