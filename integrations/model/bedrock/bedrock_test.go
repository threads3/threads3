package bedrock

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
)

func frames(evs ...[2]string) []byte {
	var out []byte
	for _, e := range evs {
		out = append(out, encodeFrame(map[string]string{":event-type": e[0], ":message-type": "event", ":content-type": "application/json"}, []byte(e[1]))...)
	}
	return out
}

func TestConverseStream(t *testing.T) {
	var got map[string]any
	var path, auth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path, auth = r.URL.EscapedPath(), r.Header.Get("Authorization")
		raw, _ := io.ReadAll(r.Body)
		json.Unmarshal(raw, &got)
		w.Header().Set("content-type", "application/vnd.amazon.eventstream")
		w.Write(frames(
			[2]string{"messageStart", `{"role":"assistant"}`},
			[2]string{"contentBlockDelta", `{"contentBlockIndex":0,"delta":{"reasoningContent":{"text":"think"}}}`},
			[2]string{"contentBlockDelta", `{"contentBlockIndex":0,"delta":{"reasoningContent":{"signature":"SIG"}}}`},
			[2]string{"contentBlockStop", `{"contentBlockIndex":0}`},
			[2]string{"contentBlockDelta", `{"contentBlockIndex":1,"delta":{"text":"Let me "}}`},
			[2]string{"contentBlockDelta", `{"contentBlockIndex":1,"delta":{"text":"check."}}`},
			[2]string{"contentBlockStart", `{"contentBlockIndex":2,"start":{"toolUse":{"toolUseId":"tu1","name":"echo"}}}`},
			[2]string{"contentBlockDelta", `{"contentBlockIndex":2,"delta":{"toolUse":{"input":"{\"x\":"}}}`},
			[2]string{"contentBlockDelta", `{"contentBlockIndex":2,"delta":{"toolUse":{"input":"1}"}}}`},
			[2]string{"contentBlockStop", `{"contentBlockIndex":2}`},
			[2]string{"messageStop", `{"stopReason":"tool_use"}`},
			[2]string{"metadata", `{"usage":{"inputTokens":10,"outputTokens":5,"cacheReadInputTokens":3}}`},
		))
	}))
	defer srv.Close()
	c := New(Config{Region: "us-west-2", Model: "us.anthropic.claude-sonnet-4-5-20250929-v1:0", Endpoint: srv.URL,
		Credentials: Credentials{AccessKeyID: "AK", SecretAccessKey: "SK"}, now: func() time.Time { return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC) }})
	req := &model.Request{System: "sys", Thinking: &model.Thinking{Effort: "low"}, ToolChoice: "required",
		Tools: []model.ToolDef{{Name: "echo", Description: "e", InputSchema: json.RawMessage(`{"type":"object"}`)}},
		Messages: []schema.Message{
			{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "q"}, {Type: schema.BlockImage, MediaType: "image/png", Data: []byte{1, 2}}}},
			{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "a", ToolName: "echo", Input: json.RawMessage(`{"x":0}`)}}},
			{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockToolResult, ToolCallID: "a", IsError: true, Content: []schema.Block{{Type: schema.BlockText, Text: "bad"}}}}},
		}}
	var deltas []string
	st, err := c.Stream(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	msg, err := model.Collect(st, func(ev model.StreamEvent) { deltas = append(deltas, ev.Type+":"+ev.Delta) })
	if err != nil {
		t.Fatal(err)
	}
	if path != "/model/us.anthropic.claude-sonnet-4-5-20250929-v1%3A0/converse-stream" ||
		!strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential=AK/20260102/us-west-2/bedrock/aws4_request, SignedHeaders=host;x-amz-date, Signature=") {
		t.Fatalf("request: %s %s", path, auth)
	}
	if len(msg.Content) != 3 || msg.Content[0].Thinking != "think" || msg.Content[0].Signature != "SIG" ||
		msg.Content[1].Text != "Let me check." || msg.Content[2].ToolCallID != "tu1" || string(msg.Content[2].Input) != `{"x":1}` ||
		msg.StopReason != schema.StopToolUse || msg.Usage.InputTokens != 10 || msg.Usage.CacheReadTokens != 3 || !msg.Usage.Known {
		t.Fatalf("message: %+v", msg)
	}
	if strings.Join(deltas, ",") != "thinking_delta:think,text_delta:Let me ,text_delta:check.,tool_call_delta:,tool_call_delta:{\"x\":,tool_call_delta:1}" {
		t.Fatalf("deltas: %v", deltas)
	}
	// request mapping
	enc, _ := json.Marshal(got)
	for _, want := range []string{`"system":[{"text":"sys"},{"cachePoint":{"type":"default"}}]`, `"toolChoice":{"any":{}}`,
		`"thinking":{"budget_tokens":2048,"type":"enabled"}`, `"image":{"format":"png","source":{"bytes":"AQI="}}`,
		`"toolResult":{"content":[{"text":"bad"}],"status":"error","toolUseId":"a"}`, `"toolUse":{"input":{"x":0},"name":"echo","toolUseId":"a"}`} {
		if !strings.Contains(string(enc), want) {
			t.Errorf("request lacks %s:\n%s", want, enc)
		}
	}
	if inf := got["inferenceConfig"].(map[string]any); inf["temperature"] != nil || inf["maxTokens"].(float64) <= 2048 {
		t.Errorf("inference config with thinking: %v", inf)
	}
}

func TestErrorsAndToolFreeHistory(t *testing.T) {
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		json.Unmarshal(raw, &got)
		switch r.Header.Get("Authorization") {
		case "Bearer overflow":
			w.Header().Set("x-amzn-ErrorType", "ValidationException")
			w.WriteHeader(400)
			w.Write([]byte(`{"message":"Input is too long for requested model."}`))
		case "Bearer throttle":
			w.Write(encodeFrame(map[string]string{":message-type": "exception", ":exception-type": "throttlingException"}, []byte(`{"message":"slow down"}`)))
		default:
			w.Write(frames([2]string{"contentBlockDelta", `{"contentBlockIndex":0,"delta":{"text":"ok"}}`}, [2]string{"messageStop", `{"stopReason":"end_turn"}`}))
		}
	}))
	defer srv.Close()
	hist := []schema.Message{
		{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "q"}}},
		{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "a", ToolName: "grep", Input: json.RawMessage(`{}`)}}},
		{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockToolResult, ToolCallID: "a"}}},
	}
	call := func(token string) (*schema.Message, error) {
		st, err := New(Config{Model: "amazon.nova-pro-v1:0", Endpoint: srv.URL, BearerToken: token}).Stream(context.Background(), &model.Request{Messages: hist})
		if err != nil {
			return nil, err
		}
		return model.Collect(st, nil)
	}
	if _, err := call("overflow"); schema.CodeOf(err) != schema.CodeContextOverflow {
		t.Fatalf("overflow: %v", err)
	}
	if _, err := call("throttle"); schema.CodeOf(err) != schema.CodeRateLimited {
		t.Fatalf("throttle: %v", err)
	}
	msg, err := call("ok")
	if err != nil || schema.Text(msg.Content) != "ok" || msg.StopReason != schema.StopEndTurn {
		t.Fatal(msg, err)
	}
	enc, _ := json.Marshal(got)
	if !strings.Contains(string(enc), `"toolConfig":{"tools":[{"toolSpec":{"description":"grep","inputSchema":{"json":{"type":"object"}},"name":"grep"}}]}`) || strings.Contains(string(enc), "cachePoint") {
		t.Fatalf("tool-free call with tool history (no cache points off Claude): %s", enc)
	}
}

func TestFromEnv(t *testing.T) {
	dir := t.TempDir()
	creds := filepath.Join(dir, "credentials")
	os.WriteFile(creds, []byte("[default]\naws_access_key_id = D\naws_secret_access_key = DS\n\n[work]\naws_access_key_id=W\naws_secret_access_key=WS\naws_session_token=WT\n"), 0o600)
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }
	m, err := FromEnv(env(map[string]string{"AWS_SHARED_CREDENTIALS_FILE": creds, "AWS_PROFILE": "work", "AWS_REGION": "eu-west-1"}), "")
	if err != nil {
		t.Fatal(err)
	}
	c := m.(*Client).cfg
	if c.Credentials != (Credentials{"W", "WS", "WT"}) || c.Region != "eu-west-1" || c.Model != DefaultModel || c.MaxContext != 200000 ||
		c.Endpoint != "https://bedrock-runtime.eu-west-1.amazonaws.com" {
		t.Fatalf("config: %+v", c)
	}
	if _, err := FromEnv(env(map[string]string{"HOME": dir}), ""); err == nil {
		t.Fatal("no credentials accepted")
	}
	m, _ = FromEnv(env(map[string]string{"AWS_BEARER_TOKEN_BEDROCK": "k"}), "meta.llama3-70b")
	if m.(*Client).cfg.BearerToken != "k" || m.Capabilities().MaxContext != 128000 || m.Capabilities().Thinking {
		t.Fatalf("bearer: %+v", m.(*Client).cfg)
	}
}
