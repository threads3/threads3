package openai_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/threads3/framework/integrations/model/openai"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
)

func TestToolChoiceNamed(t *testing.T) {
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&got)
		w.Header().Set("Content-Type", "text/event-stream")
		w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"x\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"))
	}))
	defer srv.Close()
	m := openai.New(openai.Config{APIKey: "k", BaseURL: srv.URL, Model: "gpt-x"})
	st, _ := m.Stream(t.Context(), &model.Request{
		Messages:   []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}},
		Tools:      []model.ToolDef{{Name: "final_answer", InputSchema: json.RawMessage(`{"type":"object"}`)}},
		ToolChoice: "final_answer",
	})
	_, _ = model.Collect(st, nil)
	tc, _ := got["tool_choice"].(map[string]any)
	if tc["type"] != "function" {
		t.Fatalf("tool_choice: %v", got["tool_choice"])
	}
}
