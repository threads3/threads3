// HTTP+SSE service: mount any agentkit/deep agent behind net/http with
// bearer auth, rate limiting, concurrency cap, and CORS.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/agenthttp"
	"github.com/threads3/threads3/cookbook/internal/demo"
	"github.com/threads3/threads3/integrations/model/fake"
)

func run(ctx context.Context, live bool, out io.Writer) error {
	m := demo.Model(live, fake.Reply("Hello from agenthttp!"))
	a, err := agentkit.New(m, agentkit.WithSystemPrompt("Be concise."))
	if err != nil {
		return err
	}
	handler := agenthttp.Chain(
		agenthttp.New(a),
		agenthttp.WithCORS("https://app.example.com"),
		agenthttp.WithBearerAuth("demo-token"),
		agenthttp.WithRateLimit(20, 5),
		agenthttp.WithConcurrencyLimit(8),
	)
	ts := httptest.NewServer(handler)
	defer ts.Close()

	body, _ := json.Marshal(agenthttp.ChatRequest{ThreadID: "t1", Prompt: "Say hello"})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/chat", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer demo-token")
	req.Header.Set("Content-Type", "application/json")
	resp, err := ts.Client().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	var cr agenthttp.ChatResponse
	if err := json.NewDecoder(resp.Body).Decode(&cr); err != nil {
		return err
	}
	fmt.Fprintf(out, "status=%d thread=%s reply=%q\n", resp.StatusCode, cr.ThreadID, cr.Text)
	return nil
}

func main() {
	live := flag.Bool("live", false, "use a real provider")
	flag.Parse()
	if err := run(context.Background(), *live, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
