package agentkit_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/integrations/model/openai"
	"github.com/threads3/framework/kernel"
)

// The log keeps the request after the middleware (here a dynamic prompt),
// the reply, the checkpoint it ran from, and the provider's raw exchange.
func TestModelLogRecordsWhatTheModelSaw(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"id\":\"x\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"hello there\"}}]}\n\n" +
			"data: {\"id\":\"x\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2}}\n\n" +
			"data: [DONE]\n\n"))
	}))
	defer srv.Close()
	m := openai.New(openai.Config{APIKey: "secret-key", BaseURL: srv.URL, Model: "gpt-test"})
	log := agentkit.NewModelLog(0)
	a, err := agentkit.New(m, agentkit.WithModelLog(log),
		agentkit.WithMiddleware(agentkit.DynamicPrompt("dyn", func(kernel.State) string { return "You are terse." })))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(context.Background(), "t1", agentkit.Prompt("hi")); err != nil {
		t.Fatal(err)
	}
	calls := log.Calls("t1")
	if len(calls) != 1 {
		t.Fatalf("calls: %d", len(calls))
	}
	c := calls[0]
	if !strings.Contains(string(c.Request), "You are terse.") || !strings.Contains(string(c.Request), `"hi"`) {
		t.Fatalf("request: %s", c.Request)
	}
	if c.Response == nil || agentkit.TextOf(*c.Response) != "hello there" || c.CheckpointID == "" || c.Model != "gpt-test" {
		t.Fatalf("call: %+v", c)
	}
	if len(c.Raw) != 1 || c.Raw[0].Status != 200 || !strings.Contains(c.Raw[0].Request, "You are terse.") || !strings.Contains(c.Raw[0].Response, "hello there") {
		t.Fatalf("raw: %+v", c.Raw)
	}
	for _, a := range c.Raw {
		if strings.Contains(a.Request+a.Response+a.URL, "secret-key") {
			t.Fatal("the API key leaked into the log")
		}
	}
	if got := log.Calls("other"); len(got) != 0 {
		t.Fatalf("other thread: %v", got)
	}
}
