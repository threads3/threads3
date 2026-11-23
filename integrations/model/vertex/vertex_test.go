package vertex_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/threads3/threads3/integrations/cloudauth"
	"github.com/threads3/threads3/integrations/model/vertex"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

const claudeSSE = "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m1\",\"model\":\"claude\",\"role\":\"assistant\",\"usage\":{\"input_tokens\":2,\"output_tokens\":1}}}\n\n" +
	"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n" +
	"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hi\"}}\n\n" +
	"event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n" +
	"event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\n" +
	"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"

const geminiSSE = "data: {\"responseId\":\"r\",\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"hi\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":2,\"candidatesTokenCount\":1}}\n\n"

func TestVertex(t *testing.T) {
	var gotPath, gotAuth, gotQuery string
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotAuth, gotQuery = r.URL.Path, r.Header.Get("Authorization"), r.URL.RawQuery
		raw, _ := io.ReadAll(r.Body)
		body = nil
		json.Unmarshal(raw, &body)
		if r.Header.Get("x-api-key") != "" || r.Header.Get("x-goog-api-key") != "" || r.Header.Get("anthropic-version") != "" {
			t.Errorf("api-key headers sent: %v", r.Header)
		}
		w.Header().Set("content-type", "text/event-stream")
		if strings.Contains(r.URL.Path, "/publishers/anthropic/") {
			io.WriteString(w, claudeSSE)
		} else {
			io.WriteString(w, geminiSSE)
		}
	}))
	defer srv.Close()
	run := func(m model.Model) {
		t.Helper()
		st, err := m.Stream(context.Background(), &model.Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "q"}}}}})
		if err != nil {
			t.Fatal(err)
		}
		msg, err := model.Collect(st, nil)
		if err != nil || schema.Text(msg.Content) != "hi" {
			t.Fatalf("%v %+v", err, msg)
		}
	}
	claude, _ := vertex.New(vertex.Config{Project: "p1", Location: "us-east5", Model: "claude-sonnet-4-5@20250929", Token: cloudauth.Static("ya29"), Host: srv.URL})
	run(claude)
	if gotPath != "/v1/projects/p1/locations/us-east5/publishers/anthropic/models/claude-sonnet-4-5@20250929:streamRawPredict" || gotAuth != "Bearer ya29" {
		t.Fatalf("claude: %s %s", gotPath, gotAuth)
	}
	if _, has := body["model"]; has || body["anthropic_version"] != vertex.AnthropicVersion {
		t.Fatalf("claude body: %v", body)
	}
	if claude.Info().Provider != "vertex" {
		t.Fatalf("info %+v", claude.Info())
	}
	gem, _ := vertex.New(vertex.Config{Project: "p1", Model: "gemini-2.5-pro", Token: cloudauth.Static("ya29"), Host: srv.URL})
	run(gem)
	if gotPath != "/v1/projects/p1/locations/global/publishers/google/models/gemini-2.5-pro:streamGenerateContent" || gotQuery != "alt=sse" || gotAuth != "Bearer ya29" {
		t.Fatalf("gemini: %s?%s %s", gotPath, gotQuery, gotAuth)
	}
	if _, err := vertex.New(vertex.Config{Token: cloudauth.Static("x")}); err == nil {
		t.Fatal("no project accepted")
	}
	m, err := vertex.FromEnv(func(k string) string {
		return map[string]string{"GOOGLE_OAUTH_ACCESS_TOKEN": "t", "GOOGLE_CLOUD_PROJECT": "p2"}[k]
	}, "")
	if err != nil || m.Info().Model != vertex.DefaultModel {
		t.Fatal(err, m)
	}
}

func TestVertexErrorsAndTokenFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"error":{"message":"quota exceeded"}}`, http.StatusTooManyRequests)
	}))
	defer srv.Close()

	req := &model.Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "q"}}}}}
	for _, mdl := range []string{"claude-sonnet-4-5@20250929", "gemini-2.5-pro"} {
		m, err := vertex.New(vertex.Config{Project: "p1", Model: mdl, Token: cloudauth.Static("tok"), Host: srv.URL})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := m.Stream(context.Background(), req); !errors.Is(err, schema.CodeRateLimited) {
			t.Fatalf("%s: expected CodeRateLimited, got %v", mdl, err)
		}
	}

	m, err := vertex.New(vertex.Config{Project: "p1", Model: "gemini-2.5-pro", Token: errTokenSource{errors.New("adc failure")}, Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Stream(context.Background(), req); err == nil {
		t.Fatal("expected token failure")
	}
}

type errTokenSource struct{ err error }

func (e errTokenSource) Token(context.Context) (string, error) { return "", e.err }
