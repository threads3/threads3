package serve

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/local"
)

func TestConfigErrors(t *testing.T) {
	ag := map[string]deep.EngineAgent{"a": Agent()}
	for want, cfg := range map[string]Config{
		"Token is required": {Workspace: t.TempDir(), Agents: ag},
		"no agents":         {Workspace: t.TempDir(), Token: "t"},
		`"b" is not in`:     {Workspace: t.TempDir(), Token: "t", Agents: ag, A2A: "b"},
	} {
		if _, err := New(context.Background(), cfg); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v", want, err)
		}
	}
}

func TestServeAgentHelper(t *testing.T) {
	t.Setenv("THREADS3_CONFIG_DIR", t.TempDir())
	ws := t.TempDir()
	s, err := New(context.Background(), Config{
		Workspace: ws,
		Model:     fake.Script(fake.Reply("hi")),
		Token:     "tok",
		Agents: map[string]deep.EngineAgent{
			"helper": Agent(deep.WithSystemPrompt("Be brief.")),
		},
		Local: func(lc *local.Config) { lc.NoMCP = true; lc.NoHooks = true },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	req := httptest.NewRequest(http.MethodGet, "/v1/agents", nil)
	req.Header.Set("Authorization", "Bearer tok")
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"helper"`) {
		t.Fatalf("GET /v1/agents = %d %s", rec.Code, rec.Body.String())
	}
}
