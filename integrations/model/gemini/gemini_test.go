package gemini

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
)

func server(t *testing.T, chunks []string, got *map[string]any, path, key *string) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*path, *key = r.URL.String(), r.Header.Get("x-goog-api-key")
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, got)
		w.Header().Set("content-type", "text/event-stream")
		for _, c := range chunks {
			fmt.Fprintf(w, "data: %s\r\n\r\n", c)
		}
	}))
}

func TestStreamThinkingToolsAndSignatures(t *testing.T) {
	var got map[string]any
	var path, key string
	srv := server(t, []string{
		`{"responseId":"r1","modelVersion":"gemini-test","candidates":[{"content":{"role":"model","parts":[{"text":"plan","thought":true}]}}]}`,
		`{"candidates":[{"content":{"parts":[{"text":" more","thought":true,"thoughtSignature":"SIG-T"}]}}]}`,
		`{"candidates":[{"content":{"parts":[{"text":"Let me look."}]}}]}`,
		`{"candidates":[{"content":{"parts":[{"functionCall":{"name":"weather","args":{"city":"Oslo"}},"thoughtSignature":"SIG-F"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":100,"cachedContentTokenCount":40,"candidatesTokenCount":20,"thoughtsTokenCount":7}}`,
	}, &got, &path, &key)
	defer srv.Close()
	c := New(Config{APIKey: "k-123", BaseURL: srv.URL, Model: "gemini-2.5-flash"})
	temp := 0.5
	st, err := c.Stream(context.Background(), &model.Request{System: "be brief", Temperature: &temp, ToolChoice: "required",
		Thinking: &model.Thinking{Effort: "low"},
		Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "weather?"},
			{Type: schema.BlockImage, MediaType: "image/png", Data: []byte{1, 2}}}}},
		Tools: []model.ToolDef{{Name: "weather", Description: "w", InputSchema: json.RawMessage(`{"type":"object","properties":{"city":{"type":"string"}}}`)},
			{Name: "noargs", InputSchema: json.RawMessage(`{"type":"object"}`)}}})
	if err != nil {
		t.Fatal(err)
	}
	var thinking, text, args string
	msg, err := model.Collect(st, func(ev model.StreamEvent) {
		switch ev.Type {
		case model.EventThinkingDelta:
			thinking += ev.Delta
		case model.EventTextDelta:
			text += ev.Delta
		case model.EventToolCallDelta:
			args += ev.Delta
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if path != "/models/gemini-2.5-flash:streamGenerateContent?alt=sse" || key != "k-123" {
		t.Fatalf("path %s key %q", path, key)
	}
	if thinking != "plan more" || text != "Let me look." || args != `{"city":"Oslo"}` {
		t.Fatalf("deltas %q %q %q", thinking, text, args)
	}
	if len(msg.Content) != 3 || msg.Content[0].Signature != "SIG-T" || msg.StopReason != schema.StopToolUse || msg.ID != "r1" || msg.Model != "gemini-test" {
		t.Fatalf("message %+v", msg)
	}
	call := msg.Content[2]
	if call.ToolName != "weather" || string(call.ProviderMeta[SignatureKey]) != `"SIG-F"` || call.ToolCallID == "" {
		t.Fatalf("call %+v", call)
	}
	if u := msg.Usage; !u.Known || u.InputTokens != 60 || u.CacheReadTokens != 40 || u.OutputTokens != 27 || u.ReasoningTokens != 7 {
		t.Fatalf("usage %+v", u)
	}
	gc := got["generationConfig"].(map[string]any)
	tc := gc["thinkingConfig"].(map[string]any)
	if gc["temperature"] != 0.5 || tc["thinkingBudget"] != float64(2048) || tc["includeThoughts"] != true {
		t.Fatalf("generation config %v", gc)
	}
	if fc := got["toolConfig"].(map[string]any)["functionCallingConfig"].(map[string]any); fc["mode"] != "ANY" {
		t.Fatalf("tool config %v", fc)
	}
	decls := got["tools"].([]any)[0].(map[string]any)["functionDeclarations"].([]any)
	if decls[0].(map[string]any)["parametersJsonSchema"] == nil || decls[1].(map[string]any)["parametersJsonSchema"] != nil {
		t.Fatalf("declarations %v", decls)
	}
	if !strings.Contains(fmt.Sprint(got["contents"]), "inlineData") || fmt.Sprint(got["systemInstruction"]) != "map[parts:[map[text:be brief]]]" {
		t.Fatalf("contents %v system %v", got["contents"], got["systemInstruction"])
	}

	// the next turn sends the model's parts back with their signatures,
	// and the tool result as a functionResponse (no made-up ids)
	srv2 := server(t, []string{`{"candidates":[{"content":{"parts":[{"text":"Sunny."}]},"finishReason":"STOP"}]}`}, &got, &path, &key)
	defer srv2.Close()
	c2 := New(Config{BaseURL: srv2.URL, Model: "m"})
	result := schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockToolResult, ToolCallID: call.ToolCallID, ToolName: "weather",
		Content: []schema.Block{{Type: schema.BlockText, Text: "sunny"}}}}}
	st, err = c2.Stream(context.Background(), &model.Request{ResponseFormat: &model.ResponseFormat{Name: "a", Schema: json.RawMessage(`{"type":"object"}`)},
		Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "weather?"}}}, *msg, result}})
	if err != nil {
		t.Fatal(err)
	}
	if m2, err := model.Collect(st, nil); err != nil || schema.Text(m2.Content) != "Sunny." || m2.StopReason != schema.StopEndTurn {
		t.Fatalf("%+v %v", m2, err)
	}
	contents := got["contents"].([]any)
	modelParts := contents[1].(map[string]any)["parts"].([]any)
	if contents[1].(map[string]any)["role"] != "model" || len(modelParts) != 3 ||
		modelParts[0].(map[string]any)["thoughtSignature"] != "SIG-T" || modelParts[0].(map[string]any)["thought"] != true ||
		modelParts[2].(map[string]any)["thoughtSignature"] != "SIG-F" {
		t.Fatalf("model turn %v", modelParts)
	}
	if fc := modelParts[2].(map[string]any)["functionCall"].(map[string]any); fc["id"] != nil || fc["name"] != "weather" {
		t.Fatalf("function call %v", fc)
	}
	fr := contents[2].(map[string]any)["parts"].([]any)[0].(map[string]any)["functionResponse"].(map[string]any)
	if fr["name"] != "weather" || fr["id"] != nil || fmt.Sprint(fr["response"]) != "map[output:sunny]" {
		t.Fatalf("function response %v", fr)
	}
	if gc := got["generationConfig"].(map[string]any); gc["responseMimeType"] != "application/json" || gc["responseJsonSchema"] == nil {
		t.Fatalf("response format %v", gc)
	}
}

func TestErrorsAndRefusals(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":{"code":400,"message":"The input token count (2000000) exceeds the maximum number of tokens allowed (1048576).","status":"INVALID_ARGUMENT"}}`))
	}))
	defer srv.Close()
	_, err := New(Config{BaseURL: srv.URL, Model: "m"}).Stream(context.Background(), &model.Request{})
	if schema.CodeOf(err) != schema.CodeContextOverflow {
		t.Fatalf("overflow: %v", err)
	}
	var got map[string]any
	var path, key string
	srv2 := server(t, []string{`{"promptFeedback":{"blockReason":"SAFETY"}}`}, &got, &path, &key)
	defer srv2.Close()
	st, err := New(Config{BaseURL: srv2.URL, Model: "m"}).Stream(context.Background(), &model.Request{})
	if err != nil {
		t.Fatal(err)
	}
	if m, err := model.Collect(st, nil); err != nil || m.StopReason != schema.StopRefusal {
		t.Fatalf("%+v %v", m, err)
	}
}
