package a2a_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/threads3/threads3/a2a"
	"github.com/threads3/threads3/a2ui"
	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/integrations/store/sqlite"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/runtime"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/server"
	"github.com/threads3/threads3/tool"
)

const tok = "tok"

func text(s string) *schema.Message {
	return &schema.Message{ID: "m" + s, Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
		Content: []schema.Block{{Type: schema.BlockText, Text: s}}}
}

type fx struct {
	t  *testing.T
	ts *httptest.Server
	fm *fake.Model
	e  *runtime.Engine
}

func setup(t *testing.T, mode policy.Mode, steps []fake.Step) *fx {
	t.Helper()
	return setupWith(t, mode, steps, nil)
}

func setupWith(t *testing.T, mode policy.Mode, steps []fake.Step, tune func(*a2a.Config)) *fx {
	t.Helper()
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	reg := tool.NewRegistry()
	reg.Register(tool.Func(tool.Spec{Name: "danger", Version: "1", Effect: tool.EffectExternalWrite},
		func(ctx context.Context, c tool.Call) (tool.Result, error) { return tool.TextResult("ok", false), nil }))
	reg.Register(a2ui.Tool())
	fm := fake.New(fake.Config{Steps: steps})
	e, err := runtime.New(context.Background(), runtime.Config{Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fm}, Tools: reg, Workdir: t.TempDir(),
		Retry: model.RetryConfig{MaxAttempts: 1, Sleep: func(context.Context, time.Duration) error { return nil }}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	def := agent.Definition{Name: "a2a", Model: "fake", Instructions: "x", Tools: []string{"danger"},
		Policy: policy.Config{Mode: mode}}
	cfg := a2a.Config{Engine: e, Agent: def, Name: "test agent", Description: "d", URL: "http://x/a2a/v1"}
	if tune != nil {
		tune(&cfg)
	}
	srv := a2a.New(cfg)
	ts := httptest.NewServer(server.New(server.Config{Engine: e, Token: tok, A2A: srv}))
	t.Cleanup(ts.Close)
	return &fx{t: t, ts: ts, fm: fm, e: e}
}

func (f *fx) rpc(method string, params any, version string) (result json.RawMessage, errObj *a2a.RPCError) {
	f.t.Helper()
	body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
	req, _ := http.NewRequest("POST", f.ts.URL+"/a2a/v1", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/json")
	if version != "" {
		req.Header.Set("A2A-Version", version)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		f.t.Fatal(err)
	}
	defer resp.Body.Close()
	var out struct {
		Result json.RawMessage `json:"result"`
		Error  *a2a.RPCError   `json:"error"`
	}
	json.NewDecoder(resp.Body).Decode(&out)
	return out.Result, out.Error
}

func msg(id, textS string, extra map[string]any) map[string]any {
	m := map[string]any{"messageId": id, "role": "ROLE_USER", "parts": []any{map[string]any{"text": textS}}}
	for k, v := range extra {
		m[k] = v
	}
	return map[string]any{"message": m}
}

func taskOf(t *testing.T, res json.RawMessage) a2a.Task {
	t.Helper()
	var out struct {
		Task a2a.Task `json:"task"`
	}
	if err := json.Unmarshal(res, &out); err != nil || out.Task.ID == "" {
		var tk a2a.Task
		if json.Unmarshal(res, &tk) == nil && tk.ID != "" {
			return tk
		}
		t.Fatalf("no task in %s", res)
	}
	return out.Task
}

func TestCardAndAuth(t *testing.T) {
	f := setup(t, policy.ModeFullAuto, nil)
	resp, err := http.Get(f.ts.URL + "/.well-known/agent-card.json")
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("card: %v %v", resp.StatusCode, err)
	}
	var card a2a.AgentCard
	json.NewDecoder(resp.Body).Decode(&card)
	resp.Body.Close()
	if card.Name != "test agent" || card.SupportedInterfaces[0].ProtocolBinding != "JSONRPC" ||
		card.SupportedInterfaces[0].ProtocolVersion != "1.0" || !card.Capabilities.Streaming || len(card.Skills) == 0 {
		t.Fatalf("card: %+v", card)
	}
	r, err := http.Post(f.ts.URL+"/a2a/v1", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	r.Body.Close()
	if r.StatusCode != 401 {
		t.Fatalf("unauthenticated rpc: %d", r.StatusCode)
	}
	if _, e := f.rpc("GetTask", map[string]any{"id": "x"}, ""); e == nil || e.Code != a2a.CodeVersionNotSupported {
		t.Fatalf("missing version (=0.3): %+v", e)
	}
	if _, e := f.rpc("Nope", map[string]any{}, "1.0"); e == nil || e.Code != a2a.CodeMethodNotFound {
		t.Fatalf("unknown method: %+v", e)
	}
	if _, e := f.rpc("CreateTaskPushNotificationConfig", map[string]any{}, "1.0"); e == nil || e.Code != a2a.CodePushNotSupported {
		t.Fatalf("push: %+v", e)
	}
	if _, e := f.rpc("GetExtendedAgentCard", map[string]any{}, "1.0"); e == nil || e.Code != a2a.CodeUnsupportedOperation {
		t.Fatalf("extended card without one: %+v", e)
	}
}

func TestSendMultiTurnAndErrors(t *testing.T) {
	f := setup(t, policy.ModeFullAuto, []fake.Step{{Message: text("first answer")}, {Message: text("second answer")}})
	res, e := f.rpc("SendMessage", msg("u1", "hello", nil), "1.0")
	if e != nil {
		t.Fatal(e)
	}
	t1 := taskOf(t, res)
	if t1.Status.State != a2a.StateCompleted || t1.ContextID == "" || len(t1.Artifacts) != 1 ||
		*t1.Artifacts[0].Parts[0].Text != "first answer" {
		t.Fatalf("task1: %+v", t1)
	}
	if len(t1.History) != 2 || t1.History[0].Role != a2a.RoleUser || t1.History[1].Role != a2a.RoleAgent {
		t.Fatalf("history: %+v", t1.History)
	}
	// Same messageId → same task (dedup).
	res, _ = f.rpc("SendMessage", msg("u1", "hello", nil), "1.0")
	if taskOf(t, res).ID != t1.ID {
		t.Fatal("duplicate messageId created a new task")
	}
	// Continue the context: new task, same context, model sees history.
	res, e = f.rpc("SendMessage", msg("u2", "and then?", map[string]any{"contextId": t1.ContextID}), "1.0")
	if e != nil {
		t.Fatal(e)
	}
	t2 := taskOf(t, res)
	if t2.ID == t1.ID || t2.ContextID != t1.ContextID || *t2.Artifacts[0].Parts[0].Text != "second answer" {
		t.Fatalf("task2: %+v", t2)
	}
	reqs := f.fm.Requests()
	last := reqs[len(reqs)-1]
	var sawFirst bool
	for _, m := range last.Messages {
		for _, b := range m.Content {
			if b.Text == "first answer" {
				sawFirst = true
			}
		}
	}
	if !sawFirst {
		t.Fatal("second turn did not carry the context history")
	}
	// Error mapping.
	cases := []struct {
		params any
		code   int
	}{
		{msg("u3", "x", map[string]any{"taskId": "run_missing"}), a2a.CodeTaskNotFound},
		{msg("u4", "x", map[string]any{"taskId": t1.ID}), a2a.CodeUnsupportedOperation},                // terminal
		{msg("u5", "x", map[string]any{"contextId": "made-up"}), a2a.CodeInvalidParams},                // client context
		{msg("u6", "x", map[string]any{"taskId": t1.ID, "contextId": "other"}), a2a.CodeInvalidParams}, // mismatch
		{map[string]any{"message": map[string]any{"messageId": "u7", "role": "ROLE_USER",
			"parts": []any{map[string]any{"raw": "AAECAwQF", "mediaType": "application/octet-stream"}}}}, a2a.CodeContentTypeNotSupport},
	}
	for i, c := range cases {
		if _, e := f.rpc("SendMessage", c.params, "1.0"); e == nil || e.Code != c.code {
			t.Fatalf("case %d: got %+v want %d", i, e, c.code)
		}
	}
	if _, e := f.rpc("CancelTask", map[string]any{"id": t1.ID}, "1.0"); e == nil || e.Code != a2a.CodeTaskNotCancelable {
		t.Fatalf("cancel completed: %+v", e)
	}
	// ListTasks pagination (2 tasks, pageSize 1).
	res, _ = f.rpc("ListTasks", map[string]any{"pageSize": 1}, "1.0")
	var page struct {
		Tasks         []a2a.Task `json:"tasks"`
		NextPageToken string     `json:"nextPageToken"`
		TotalSize     int        `json:"totalSize"`
	}
	json.Unmarshal(res, &page)
	if len(page.Tasks) != 1 || page.NextPageToken == "" || page.TotalSize != 2 || page.Tasks[0].ID != t2.ID || page.Tasks[0].Artifacts != nil {
		t.Fatalf("page1: %s", res)
	}
	res, _ = f.rpc("ListTasks", map[string]any{"pageSize": 1, "pageToken": page.NextPageToken}, "1.0")
	json.Unmarshal(res, &page)
	if len(page.Tasks) != 1 || page.Tasks[0].ID != t1.ID || page.NextPageToken != "" {
		t.Fatalf("page2: %s", res)
	}
}

// TestApprovalIsInputRequiredAndCancel: a tool call needing the owner's
// approval surfaces as INPUT_REQUIRED; CancelTask cancels it.
func TestApprovalIsInputRequiredAndCancel(t *testing.T) {
	f := setup(t, policy.ModeSuggest, []fake.Step{{Message: &schema.Message{ID: "t", Role: schema.RoleAssistant,
		StopReason: schema.StopToolUse, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1",
			ToolName: "danger", Input: json.RawMessage(`{}`)}}}}})
	res, e := f.rpc("SendMessage", msg("u1", "do it", nil), "1.0")
	if e != nil {
		t.Fatal(e)
	}
	tk := taskOf(t, res)
	if tk.Status.State != a2a.StateInputRequired || tk.Status.Message == nil ||
		!strings.Contains(*tk.Status.Message.Parts[0].Text, "approve") {
		t.Fatalf("want input-required: %+v", tk.Status)
	}
	res, e = f.rpc("CancelTask", map[string]any{"id": tk.ID}, "1.0")
	if e != nil || taskOf(t, res).Status.State != a2a.StateCanceled {
		t.Fatalf("cancel: %s %+v", res, e)
	}
	if _, e := f.rpc("SubscribeToTask", map[string]any{"id": tk.ID}, "1.0"); e == nil || e.Code != a2a.CodeUnsupportedOperation {
		t.Fatalf("subscribe terminal: %+v", e)
	}
}

func TestStreaming(t *testing.T) {
	f := setup(t, policy.ModeFullAuto, []fake.Step{{Message: text("streamed answer")}})
	body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 7, "method": "SendStreamingMessage",
		"params": msg("s1", "go", nil)})
	req, _ := http.NewRequest("POST", f.ts.URL+"/a2a/v1", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("A2A-Version", "1.0")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("content-type %q", resp.Header.Get("Content-Type"))
	}
	var events []a2a.StreamResponse
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var env struct {
			ID     int                `json:"id"`
			Result a2a.StreamResponse `json:"result"`
		}
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &env); err != nil || env.ID != 7 {
			t.Fatalf("bad event %q", line)
		}
		events = append(events, env.Result)
	}
	if len(events) < 2 || events[0].Task == nil {
		t.Fatalf("stream must start with the task: %+v", events)
	}
	lastArt := events[len(events)-1].ArtifactUpdate
	if lastArt == nil || *lastArt.Artifact.Parts[0].Text != "streamed answer" || !lastArt.LastChunk {
		t.Fatalf("stream must end with the result artifact: %+v", events[len(events)-1])
	}
	var sawCompleted bool
	for _, ev := range events {
		if ev.StatusUpdate != nil && ev.StatusUpdate.Status.State == a2a.StateCompleted {
			sawCompleted = true
		}
	}
	if !sawCompleted && events[0].Task.Status.State != a2a.StateCompleted {
		t.Fatal("no completed status in stream")
	}
}

// A2UI over A2A: the card advertises the extension when the agent has
// render_ui; a message offering a v1.0 renderer gets the rendered UI as an
// application/a2ui+json DataPart, one that does not gets none; a
// renderer's action DataPart reaches the agent as the action message.
func TestA2UIExtension(t *testing.T) {
	form := `{"version":"1.0","createSurface":{"surfaceId":"pick","catalogId":"` + a2ui.BasicCatalogID + `","components":[` +
		`{"id":"root","component":"Button","child":"label","action":{"event":{"name":"go"}}},{"id":"label","component":"Text","text":"Go"}]}}`
	render := &schema.Message{ID: "mr", Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{{Type: schema.BlockToolUse,
		ToolCallID: "c1", ToolName: a2ui.ToolName, Input: json.RawMessage(`{"messages":[` + form + `]}`)}}}
	f := setupWith(t, policy.ModeFullAuto, []fake.Step{{Message: render}, {Message: text("pick one")}, {Message: render}, {Message: text("again")}, {Message: text("thanks")}},
		func(c *a2a.Config) { c.Agent.Tools = append(c.Agent.Tools, a2ui.ToolName) })
	resp, _ := http.Get(f.ts.URL + "/.well-known/agent-card.json")
	var card a2a.AgentCard
	json.NewDecoder(resp.Body).Decode(&card)
	resp.Body.Close()
	if len(card.Capabilities.Extensions) != 1 || card.Capabilities.Extensions[0].URI != a2ui.ExtensionURI {
		t.Fatalf("card extensions: %+v", card.Capabilities.Extensions)
	}
	caps := map[string]any{"metadata": map[string]any{"a2uiRendererCapabilities": map[string]any{"1.0": map[string]any{"supportedCatalogIds": []string{a2ui.BasicCatalogID}}}}}
	res, e := f.rpc("SendMessage", msg("u1", "show options", caps), "1.0")
	if e != nil {
		t.Fatal(e)
	}
	tk := taskOf(t, res)
	var ui *a2a.Part
	for _, a := range tk.Artifacts {
		for i := range a.Parts {
			if a.Parts[i].Metadata["mimeType"] == a2ui.MIMEType {
				ui = &a.Parts[i]
			}
		}
	}
	if ui == nil || !strings.Contains(string(ui.Data), `"surfaceId":"pick"`) {
		t.Fatalf("no A2UI part: %+v", tk.Artifacts)
	}
	// another instance (or a restart) answers GetTask the same: the offer
	// is kept on the stored input
	srv2 := a2a.New(a2a.Config{Engine: f.e, Agent: agent.Definition{Name: "a2a", Model: "fake", Tools: []string{a2ui.ToolName}}, URL: "http://x/a2a/v1"})
	ts2 := httptest.NewServer(server.New(server.Config{Engine: f.e, Token: tok, A2A: srv2}))
	defer ts2.Close()
	f2 := &fx{t: t, ts: ts2, fm: f.fm, e: f.e}
	got, e := f2.rpc("GetTask", map[string]any{"id": tk.ID}, "1.0")
	if e != nil || !strings.Contains(string(got), a2ui.MIMEType) {
		t.Fatalf("A2UI lost on another instance: %s %+v", got, e)
	}
	res, _ = f.rpc("SendMessage", msg("u2", "show again", map[string]any{"contextId": tk.ContextID}), "1.0")
	for _, a := range taskOf(t, res).Artifacts {
		if a.ArtifactID == "a2ui" {
			t.Fatal("A2UI sent to a renderer that did not offer it")
		}
	}
	action := map[string]any{"message": map[string]any{"messageId": "u3", "role": "ROLE_USER", "contextId": tk.ContextID,
		"parts": []any{map[string]any{"data": []any{map[string]any{"version": "1.0", "action": map[string]any{"name": "go", "surfaceId": "pick",
			"sourceComponentId": "root", "timestamp": "2026-11-12T10:00:00Z", "context": map[string]any{}}}}, "metadata": map[string]any{"mimeType": a2ui.MIMEType}}}}}
	if _, e := f.rpc("SendMessage", action, "1.0"); e != nil {
		t.Fatal(e)
	}
	reqs := f.fm.Requests()
	last := reqs[len(reqs)-1].Messages
	if got := schema.Text(last[len(last)-1].Content); !strings.HasPrefix(got, "[UI action] go") {
		t.Fatalf("action as user text: %q", got)
	}
}
