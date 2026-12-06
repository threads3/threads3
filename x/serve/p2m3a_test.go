package serve

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

func TestResponsesRunAndChain(t *testing.T) {
	s, _ := testServer(t, fake.Reply("first"), fake.Reply("second"))
	h := s.Handler()
	w := post(t, h, "/v1/responses", map[string]any{"model": "tester", "input": "one"})
	if w.Code != 200 {
		t.Fatalf("first: %d %s", w.Code, w.Body)
	}
	var first struct {
		ID     string `json:"id"`
		Object string `json:"object"`
		Status string `json:"status"`
		Output []struct {
			Type    string `json:"type"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"output"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &first); err != nil {
		t.Fatal(err)
	}
	if first.Object != "response" || first.Status != "completed" || first.ID == "" || len(first.Output) == 0 || first.Output[0].Content[0].Text != "first" {
		t.Fatalf("response %#v", first)
	}
	w = post(t, h, "/v1/responses", map[string]any{"model": "tester", "input": "two", "previous_response_id": first.ID})
	if w.Code != 200 || !strings.Contains(w.Body.String(), "second") {
		t.Fatalf("chain: %d %s", w.Code, w.Body)
	}
}

func TestResponsesStreaming(t *testing.T) {
	s, _ := testServer(t, fake.Reply("hello"))
	h := s.Handler()
	raw, _ := json.Marshal(map[string]any{"model": "tester", "input": "hi", "stream": true})
	r := httptest.NewRequest("POST", "/v1/responses", bytes.NewReader(raw))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	body := w.Body.String()
	for _, want := range []string{"event: response.created", "event: response.output_text.delta", `"delta":"hello"`, "event: response.completed"} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %q in %s", want, body)
		}
	}
}

func TestResponsesRejectsMalformedPreviousID(t *testing.T) {
	s, _ := testServer(t)
	h := s.Handler()
	w := post(t, h, "/v1/responses", map[string]any{"model": "tester", "input": "hi", "previous_response_id": "bad"})
	if w.Code != 400 {
		t.Fatalf("status %d %s", w.Code, w.Body)
	}
}

func TestAGUIStream(t *testing.T) {
	s, _ := testServer(t, fake.Reply("hello"))
	h := s.Handler()
	raw, _ := json.Marshal(map[string]any{
		"threadId": "agui-1", "runId": "run-1",
		"messages": []map[string]string{{"id": "u1", "role": "user", "content": "hi"}},
	})
	r := httptest.NewRequest("POST", "/v1/agui/tester", bytes.NewReader(raw))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	body := w.Body.String()
	for _, want := range []string{`"type":"RUN_STARTED"`, `"type":"TEXT_MESSAGE_START"`, `"delta":"hello"`, `"type":"TEXT_MESSAGE_END"`, `"type":"RUN_FINISHED"`} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %q in %s", want, body)
		}
	}
}

func TestAGUIValidation(t *testing.T) {
	s, _ := testServer(t)
	h := s.Handler()
	w := post(t, h, "/v1/agui/tester", map[string]any{"threadId": "agui-1", "runId": "run-1"})
	if w.Code != 400 {
		t.Fatalf("status %d %s", w.Code, w.Body)
	}
}

func TestAGUIReconcilesTranscriptPrefix(t *testing.T) {
	s, _ := testServer(t, fake.Reply("hello"), fake.Reply("next answer"))
	h := s.Handler()
	run := func(runID, content string, messages []map[string]string) *httptest.ResponseRecorder {
		raw, _ := json.Marshal(map[string]any{"threadId": "agui-chain", "runId": runID, "messages": messages})
		r := httptest.NewRequest("POST", "/v1/agui/tester", bytes.NewReader(raw))
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	first := run("run-1", "", []map[string]string{{"role": "user", "content": "hi"}})
	if first.Code != 200 || !strings.Contains(first.Body.String(), "hello") {
		t.Fatalf("first %d %s", first.Code, first.Body)
	}
	second := run("run-2", "", []map[string]string{
		{"role": "user", "content": "hi"},
		{"role": "assistant", "content": "hello"},
		{"role": "user", "content": "next"},
	})
	if second.Code != 200 || !strings.Contains(second.Body.String(), "next answer") {
		t.Fatalf("second %d %s", second.Code, second.Body)
	}
	conflict := run("run-3", "", []map[string]string{{"role": "user", "content": "different"}})
	if conflict.Code != 409 {
		t.Fatalf("conflict %d %s", conflict.Code, conflict.Body)
	}
}

func TestAGUIRunIDIsIdempotencyKey(t *testing.T) {
	s, _ := testServer(t, fake.Reply("hello"))
	h := s.Handler()
	run := func() *httptest.ResponseRecorder {
		raw, _ := json.Marshal(map[string]any{
			"threadId": "agui-key", "runId": "run-key",
			"messages": []map[string]string{{"role": "user", "content": "hi"}},
		})
		r := httptest.NewRequest("POST", "/v1/agui/tester", bytes.NewReader(raw))
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	if w := run(); w.Code != 200 || !strings.Contains(w.Body.String(), "hello") {
		t.Fatalf("first %d %s", w.Code, w.Body)
	}
	if w := run(); w.Code != 200 || !strings.Contains(w.Body.String(), `"type":"RUN_FINISHED"`) {
		t.Fatalf("retry %d %s", w.Code, w.Body)
	}
}

func TestAGUIRejectsClientTools(t *testing.T) {
	s, _ := testServer(t)
	h := s.Handler()
	w := post(t, h, "/v1/agui/tester", map[string]any{
		"threadId": "agui-tools", "runId": "run-tools",
		"messages": []map[string]string{{"role": "user", "content": "hi"}},
		"tools":    []map[string]any{{"name": "client_tool", "parameters": map[string]any{}}},
	})
	if w.Code != 400 {
		t.Fatalf("status %d %s", w.Code, w.Body)
	}
}

func TestAGUIAcceptsEmptyClientState(t *testing.T) {
	s, _ := testServer(t, fake.Reply("hello"))
	h := s.Handler()
	w := post(t, h, "/v1/agui/tester", map[string]any{
		"threadId": "agui-empty-state", "runId": "run-empty-state", "state": map[string]any{},
		"messages": []map[string]string{{"role": "user", "content": "hi"}},
	})
	if w.Code != 200 {
		t.Fatalf("status %d %s", w.Code, w.Body)
	}
}

func TestResponsesIncludesToolCallsInFinalOutput(t *testing.T) {
	lookup := tool.Func(tool.Spec{Name: "lookup", Idempotent: true, Effect: tool.EffectReadOnly, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("answer", false), nil })
	store := log.NewMemory()
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(fake.CallID("c1", "lookup", `{}`), fake.Reply("done")), Store: store, Tools: []tool.Tool{lookup}})
	if err != nil {
		t.Fatal(err)
	}
	s := serverWithAgent(t, store, a)
	w := post(t, s.Handler(), "/v1/responses", map[string]any{"model": "tester", "input": "look"})
	if w.Code != 200 {
		t.Fatalf("status %d %s", w.Code, w.Body)
	}
	body := w.Body.String()
	if !strings.Contains(body, `"type":"function_call"`) || !strings.Contains(body, `"call_id":"c1"`) || !strings.Contains(body, `"text":"done"`) {
		t.Fatalf("output %s", body)
	}
}

func TestResponseUsageUsesTotalInput(t *testing.T) {
	got := responseUsage(&schema.Usage{InputTokens: 30, OutputTokens: 20, CacheReadTokens: 70, Known: true})
	if got["input_tokens"] != 100 || got["total_tokens"] != 120 {
		t.Fatalf("response usage %v", got)
	}
}
