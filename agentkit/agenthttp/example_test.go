package agenthttp_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/agenthttp"
	"github.com/threads3/threads3/integrations/model/fake"
)

func ExampleNew() {
	a, _ := agentkit.New(fake.Script(fake.Reply("Hello over HTTP.")))
	h := agenthttp.New(a)

	req := httptest.NewRequest(http.MethodPost, "/chat", strings.NewReader(`{"prompt":"hi"}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	var resp agenthttp.ChatResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	fmt.Println(rec.Code, resp.Text)
	// Output:
	// 200 Hello over HTTP.
}
