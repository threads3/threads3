package agenthttp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/agenthttp"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

func TestChatApproveStreamAndThreadEndpoints(t *testing.T) {
	type in struct {
		Env string `json:"env"`
	}
	deploy := tool.External("deploy", "Deploy", func(_ context.Context, a in) (string, error) {
		return "shipped " + a.Env, nil
	})
	m := fake.Script(
		fake.Call("deploy", in{Env: "prod"}),
		fake.Reply("Production updated."),
	)
	a, err := agentkit.New(m,
		agentkit.WithTools(deploy),
		agentkit.WithMiddleware(agentkit.HumanInTheLoop(map[string]agentkit.InterruptConfig{"deploy": {}})),
	)
	if err != nil {
		t.Fatal(err)
	}
	h := agenthttp.New(a, agenthttp.Options{Inspect: true})

	// 1. POST /chat pauses for approval
	req := httptest.NewRequest(http.MethodPost, "/chat", strings.NewReader(`{"thread_id":"t1","prompt":"deploy prod"}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /chat = %d %s", rec.Code, rec.Body.String())
	}
	var cr agenthttp.ChatResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &cr); err != nil || !cr.Interrupted || len(cr.Approvals) != 1 {
		t.Fatalf("chat resp = %+v err=%v", cr, err)
	}

	// 2. GET /threads/t1 shows pending approvals
	req = httptest.NewRequest(http.MethodGet, "/threads/t1", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"deploy"`) {
		t.Fatalf("GET /threads/t1 = %d %s", rec.Code, rec.Body.String())
	}

	// 3. POST /approve?stream=1 resumes and streams SSE events
	req = httptest.NewRequest(http.MethodPost, "/approve?stream=1", bytes.NewBufferString(`{"thread_id":"t1","approve_all":true}`))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Header().Get("Content-Type"), "text/event-stream") ||
		rec.Header().Get("X-Accel-Buffering") != "no" || rec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("POST /approve?stream=1 = %d %v %s", rec.Code, rec.Header(), rec.Body.String())
	}
	body := rec.Body.String()
	for _, want := range []string{"event: started", "event: tool_start", "event: tool_result", "event: text", "Production updated.", "event: done"} {
		if !strings.Contains(body, want) {
			t.Fatalf("SSE lacks %q:\n%s", want, body)
		}
	}

	// 4. Optional /inspect/ mount serves debugger /info (with chain) and /chain
	req = httptest.NewRequest(http.MethodGet, "/inspect/info", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"threads":false`) || !strings.Contains(rec.Body.String(), `"chain":true`) {
		t.Fatalf("GET /inspect/info = %d %s", rec.Code, rec.Body.String())
	}
	req = httptest.NewRequest(http.MethodGet, "/inspect/chain", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"human_in_the_loop"`) {
		t.Fatalf("GET /inspect/chain = %d %s", rec.Code, rec.Body.String())
	}

	// 5. GET /healthz
	req = httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"ok"`) {
		t.Fatalf("GET /healthz = %d %s", rec.Code, rec.Body.String())
	}
}

func TestMultimodalChatAndContinueEndpoints(t *testing.T) {
	var seenBlocks []schema.Block
	m := model.FromFunc(
		model.Info{Provider: "fake", Model: "m"},
		model.Capabilities{Images: true, Documents: true},
		func(_ context.Context, req *model.Request) (*schema.Message, error) {
			seenBlocks = req.Messages[len(req.Messages)-1].Content
			return &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: "analyzed"}}}, nil
		},
	)
	a, err := agentkit.New(m)
	if err != nil {
		t.Fatal(err)
	}
	h := agenthttp.New(a)

	// Multimodal chat with image URL + inline PDF
	payload := `{"thread_id":"mm1","prompt":"check these","parts":[{"type":"image","url":"https://example.com/a.png"},{"type":"pdf","name":"doc.pdf","data":"JVBERi0xLjQ="}]}`
	req := httptest.NewRequest(http.MethodPost, "/chat", strings.NewReader(payload))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"analyzed"`) {
		t.Fatalf("multimodal /chat = %d %s", rec.Code, rec.Body.String())
	}
	if len(seenBlocks) != 3 || seenBlocks[1].Type != schema.BlockImage || seenBlocks[2].Type != schema.BlockDocument {
		t.Fatalf("blocks = %+v", seenBlocks)
	}

	// Invalid part type rejected with 400
	req = httptest.NewRequest(http.MethodPost, "/chat", strings.NewReader(`{"parts":[{"type":"bogus"}]}`))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid part = %d %s", rec.Code, rec.Body.String())
	}

	// POST /continue on existing thread succeeds; unknown thread returns 404
	req = httptest.NewRequest(http.MethodPost, "/continue", strings.NewReader(`{"thread_id":"mm1"}`))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /continue existing = %d %s", rec.Code, rec.Body.String())
	}
	req = httptest.NewRequest(http.MethodPost, "/continue", strings.NewReader(`{"thread_id":"missing"}`))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("POST /continue missing = %d %s", rec.Code, rec.Body.String())
	}
}

func TestSchemaErrorStatusMapping(t *testing.T) {
	m := model.FromFunc(model.Info{Provider: "fake", Model: "m"}, model.Capabilities{},
		func(context.Context, *model.Request) (*schema.Message, error) {
			return nil, schema.Errorf(schema.CodeRateLimited, "slow down")
		})
	a, err := agentkit.New(m)
	if err != nil {
		t.Fatal(err)
	}
	h := agenthttp.New(a)
	req := httptest.NewRequest(http.MethodPost, "/chat", strings.NewReader(`{"prompt":"hi"}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("status=%d headers=%v body=%s", rec.Code, rec.Header(), rec.Body.String())
	}
}
