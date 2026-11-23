package azure_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/threads3/threads3/integrations/cloudauth"
	"github.com/threads3/threads3/integrations/model/azure"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

const responsesSSE = "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"hi\"}\n\n" +
	"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"r1\",\"model\":\"dep\",\"status\":\"completed\",\"usage\":{\"input_tokens\":3,\"output_tokens\":1}}}\n\n"

func server(t *testing.T, check func(r *http.Request, body map[string]any)) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		json.Unmarshal(raw, &body)
		check(r, body)
		w.Header().Set("content-type", "text/event-stream")
		io.WriteString(w, responsesSSE)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func run(t *testing.T, m model.Model) {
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

func TestAPIKeyOnV1(t *testing.T) {
	srv := server(t, func(r *http.Request, body map[string]any) {
		if r.URL.Path != "/openai/v1/responses" || r.Header.Get("api-key") != "k" || r.Header.Get("Authorization") != "" || body["model"] != "my-gpt" {
			t.Errorf("request: %s %v %v", r.URL.Path, r.Header, body["model"])
		}
	})
	m, err := azure.FromEnv(func(k string) string {
		return map[string]string{"AZURE_OPENAI_ENDPOINT": srv.URL + "/", "AZURE_OPENAI_API_KEY": "k"}[k]
	}, "my-gpt")
	if err != nil {
		t.Fatal(err)
	}
	if m.Info().Provider != "azure" || m.Info().Model != "my-gpt" {
		t.Fatalf("info: %+v", m.Info())
	}
	run(t, m)
}

func TestEntraID(t *testing.T) {
	srv := server(t, func(r *http.Request, _ map[string]any) {
		if r.URL.Path != "/openai/v1/responses" || r.Header.Get("Authorization") != "Bearer tok" || r.Header.Get("api-key") != "" {
			t.Errorf("request: %s %v", r.URL.Path, r.Header)
		}
	})
	m, err := azure.New(azure.Config{Endpoint: srv.URL + "/openai/v1", Deployment: "d", Credential: cloudauth.Static("tok")})
	if err != nil {
		t.Fatal(err)
	}
	run(t, m)
	if _, err := azure.New(azure.Config{Endpoint: srv.URL, Deployment: "d"}); err == nil {
		t.Fatal("no credentials accepted")
	}
	if _, err := azure.FromEnv(func(string) string { return "" }, "d"); err == nil {
		t.Fatal("no endpoint accepted")
	}
}

func TestAzureRateLimitAndTokenFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "2")
		http.Error(w, `{"error":{"message":"slow down"}}`, http.StatusTooManyRequests)
	}))
	defer srv.Close()

	m, err := azure.New(azure.Config{Endpoint: srv.URL, Deployment: "dep", APIKey: "k"})
	if err != nil {
		t.Fatal(err)
	}
	req := &model.Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "q"}}}}}
	if _, err := m.Stream(context.Background(), req); !errors.Is(err, schema.CodeRateLimited) {
		t.Fatalf("expected CodeRateLimited, got %v", err)
	}

	m2, err := azure.New(azure.Config{Endpoint: srv.URL, Deployment: "dep", Credential: errTokenSource{errors.New("entra unavailable")}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m2.Stream(context.Background(), req); err == nil {
		t.Fatal("expected credential error")
	}
}

type errTokenSource struct{ err error }

func (e errTokenSource) Token(context.Context) (string, error) { return "", e.err }
