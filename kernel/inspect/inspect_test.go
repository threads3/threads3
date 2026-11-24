package inspect_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/kernel/checkpoint"
	"github.com/threads3/threads3/kernel/inspect"
)

func graph(t *testing.T, sv checkpoint.Saver) *kernel.Runnable {
	t.Helper()
	count := kernel.NewReducedChannel("count", kernel.Sum[int])
	g := kernel.New(count).
		AddNode("inc", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			return kernel.Update(count.Set(1)), nil
		}).
		AddNode("ask", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			v, err := kernel.InterruptAs[int](ctx, "how much more?")
			if err != nil {
				return nil, err
			}
			return kernel.Update(count.Set(v)), nil
		}).
		AddEdge(kernel.START, "inc").AddEdge("inc", "ask")
	r, err := g.Compile(kernel.WithCheckpointer(sv))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func call(t *testing.T, h http.Handler, method, path, body string, want int) map[string]any {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != want {
		t.Fatalf("%s %s: %d %s", method, path, rec.Code, rec.Body)
	}
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return out
}

func TestInspectThreadStateHistoryForkAndResume(t *testing.T) {
	ctx := context.Background()
	sv := checkpoint.NewMemory()
	r := graph(t, sv)
	if _, err := r.Invoke(ctx, kernel.Thread("t1"), kernel.Values()); err != nil {
		t.Fatal(err)
	}
	h := inspect.Handler(r, inspect.Options{Saver: sv})

	if g := call(t, h, "GET", "/graph", "", 200); !strings.Contains(g["mermaid"].(string), "inc") {
		t.Fatalf("graph: %v", g)
	}
	if th := call(t, h, "GET", "/threads", "", 200); len(th["threads"].([]any)) != 1 {
		t.Fatalf("threads: %v", th)
	}
	st := call(t, h, "GET", "/threads/t1/state", "", 200)
	if st["next"].([]any)[0] != "ask" || len(st["interrupts"].([]any)) != 1 {
		t.Fatalf("state: %v", st)
	}
	hist := call(t, h, "GET", "/threads/t1/history", "", 200)["history"].([]any)
	if len(hist) < 2 {
		t.Fatalf("history: %v", hist)
	}
	// time travel: read an older checkpoint
	oldest := hist[len(hist)-1].(map[string]any)["checkpoint_id"].(string)
	call(t, h, "GET", "/threads/t1/state?checkpoint="+oldest, "", 200)
	call(t, h, "GET", "/threads/nope/state", "", 404)

	// fork: write count as if "inc" had returned it
	fork := call(t, h, "POST", "/threads/t1/state", `{"as_node":"inc","values":{"count":5}}`, 200)
	if fork["checkpoint_id"] == "" {
		t.Fatalf("fork: %v", fork)
	}
	// the fork schedules "ask" again: run to its pause, then answer it
	paused := call(t, h, "POST", "/threads/t1/run", `{}`, 200)
	if len(paused["interrupts"].([]any)) != 1 {
		t.Fatalf("after fork: %v", paused)
	}
	done := call(t, h, "POST", "/threads/t1/run", `{"resume":10}`, 200)
	if v := done["values"].(map[string]any)["count"].(float64); v != 16 {
		t.Fatalf("after resume count = %v (%v)", v, done)
	}

	ro := inspect.Handler(r, inspect.Options{ReadOnly: true})
	call(t, ro, "POST", "/threads/t1/run", `{}`, 403)
	call(t, ro, "GET", "/threads", "", 200) // the Runnable's own saver lists them
	if info := call(t, ro, "GET", "/info", "", 200); info["read_only"] != true || info["threads"] != true {
		t.Fatalf("info: %v", info)
	}
}

// The debugger page and its assets are served with a strict CSP; the
// script renders values as text only.
func TestInspectServesTheDebuggerUI(t *testing.T) {
	h := inspect.Handler(graph(t, checkpoint.NewMemory()), inspect.Options{})
	for _, c := range []struct{ path, want string }{
		{"/", "threads3 inspector"},
		{"/app.js", "textContent"},
		{"/app.css", "font"},
	} {
		req := httptest.NewRequest("GET", c.path, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != 200 || !strings.Contains(rec.Body.String(), c.want) {
			t.Fatalf("%s: %d %.80s", c.path, rec.Code, rec.Body)
		}
		if csp := rec.Header().Get("Content-Security-Policy"); !strings.Contains(csp, "script-src 'self'") || strings.Contains(csp, "unsafe") {
			t.Fatalf("%s CSP: %q", c.path, csp)
		}
	}
	req := httptest.NewRequest("GET", "/app.js", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	for _, sink := range []string{"innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "eval("} {
		if strings.Contains(rec.Body.String(), sink) {
			t.Fatalf("app.js uses %s", sink)
		}
	}
}

// The graph endpoint carries the topology; a streamed resume sends the
// task / updates events and ends with done.
func TestInspectTopologyAndStreamedRun(t *testing.T) {
	ctx := context.Background()
	sv := checkpoint.NewMemory()
	r := graph(t, sv)
	if _, err := r.Invoke(ctx, kernel.Thread("t1"), kernel.Values()); err != nil {
		t.Fatal(err)
	}
	h := inspect.Handler(r, inspect.Options{})
	g := call(t, h, "GET", "/graph", "", 200)
	topo := g["topology"].(map[string]any)
	if nodes := topo["nodes"].([]any); len(nodes) != 4 || nodes[0] != "__start__" || nodes[3] != "__end__" {
		t.Fatalf("nodes: %v", nodes)
	}
	if edges := topo["edges"].([]any); len(edges) != 2 {
		t.Fatalf("edges: %v", edges)
	}
	req := httptest.NewRequest("POST", "/threads/t1/run?stream=1", strings.NewReader(`{"resume":3}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	body := rec.Body.String()
	if rec.Code != 200 || rec.Header().Get("Content-Type") != "text/event-stream" {
		t.Fatalf("stream: %d %s", rec.Code, body)
	}
	for _, want := range []string{"event: task\n", "event: updates\n", `"writes":{"count":3}`, "event: done\n", `"interrupted":false`} {
		if !strings.Contains(body, want) {
			t.Fatalf("stream lacks %q:\n%s", want, body)
		}
	}
	st := call(t, h, "GET", "/threads/t1/state", "", 200)
	if v := st["values"].(map[string]any)["count"].(float64); v != 4 {
		t.Fatalf("count after streamed resume: %v", v)
	}
	// errors arrive as an error event
	req = httptest.NewRequest("POST", "/threads/t1/run?stream=1", strings.NewReader(`{"resume":1}`))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if !strings.Contains(rec.Body.String(), "event: error\n") {
		t.Fatalf("expected an error event: %s", rec.Body)
	}
}

// New input runs the graph again from START with the writes applied
// through the reducers.
func TestInspectNewInput(t *testing.T) {
	ctx := context.Background()
	count := kernel.NewReducedChannel("count", kernel.Sum[int])
	g := kernel.New(count).
		AddNode("inc", func(context.Context, kernel.State) (*kernel.Command, error) { return kernel.Update(count.Set(1)), nil }).
		AddEdge(kernel.START, "inc")
	r, err := g.Compile()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values()); err != nil {
		t.Fatal(err)
	}
	h := inspect.Handler(r, inspect.Options{})
	done := call(t, h, "POST", "/threads/t/run", `{"input":{"count":10}}`, 200)
	if v := done["values"].(map[string]any)["count"].(float64); v != 12 { // 1 + 10 + 1
		t.Fatalf("count = %v", v)
	}
	call(t, h, "POST", "/threads/t/run", `{"input":{"count":1},"resume":true}`, 400)
}

func TestInspectLightHistory(t *testing.T) {
	ctx := context.Background()
	r := graph(t, checkpoint.NewMemory())
	if _, err := r.Invoke(ctx, kernel.Thread("t1"), kernel.Values()); err != nil {
		t.Fatal(err)
	}
	h := inspect.Handler(r, inspect.Options{})
	for _, it := range call(t, h, "GET", "/threads/t1/history?values=0", "", 200)["history"].([]any) {
		if _, has := it.(map[string]any)["values"]; has {
			t.Fatalf("light history carries values: %v", it)
		}
	}
	full := call(t, h, "GET", "/threads/t1/history", "", 200)["history"].([]any)
	if _, has := full[0].(map[string]any)["values"]; !has {
		t.Fatal("full history lost its values")
	}
}

type fakeLog map[string][]string

func (f fakeLog) ModelCalls(thread string) any { return f[thread] }

func TestInspectModelIO(t *testing.T) {
	r := graph(t, checkpoint.NewMemory())
	call(t, inspect.Handler(r, inspect.Options{}), "GET", "/threads/t1/model-io", "", 404)
	h := inspect.Handler(r, inspect.Options{ModelLog: fakeLog{"t1": {"call-1"}}})
	if info := call(t, h, "GET", "/info", "", 200); info["model_io"] != true {
		t.Fatalf("info: %v", info)
	}
	if got := call(t, h, "GET", "/threads/t1/model-io", "", 200)["calls"].([]any); len(got) != 1 || got[0] != "call-1" {
		t.Fatalf("calls: %v", got)
	}
}

func TestInspectChainEndpoint(t *testing.T) {
	r := graph(t, checkpoint.NewMemory())
	plain := inspect.Handler(r, inspect.Options{})
	if info := call(t, plain, "GET", "/info", "", 200); info["chain"] != false {
		t.Fatalf("plain info: %v", info)
	}
	call(t, plain, "GET", "/chain", "", 404)

	chain := map[string]any{
		"digest":     "sha256:abc",
		"middleware": []map[string]any{{"name": "todo_list", "hooks": []string{"wrap_tool_call"}}},
	}
	h := inspect.Handler(r, inspect.Options{Chain: chain})
	if info := call(t, h, "GET", "/info", "", 200); info["chain"] != true {
		t.Fatalf("chain info: %v", info)
	}
	got := call(t, h, "GET", "/chain", "", 200)
	if got["digest"] != "sha256:abc" || len(got["middleware"].([]any)) != 1 {
		t.Fatalf("chain: %v", got)
	}
}

func TestInspectRejectsCrossSitePOST(t *testing.T) {
	r := graph(t, checkpoint.NewMemory())
	h := inspect.Handler(r, inspect.Options{})

	cases := []struct {
		name   string
		origin string
		sfs    string
		ct     string
		want   int
	}{
		{"cross-origin", "https://evil.example", "", "application/json", http.StatusForbidden},
		{"cross-site fetch metadata", "", "cross-site", "application/json", http.StatusForbidden},
		{"text/plain no-cors form", "", "", "text/plain", http.StatusUnsupportedMediaType},
		{"same-origin allowed", "http://127.0.0.1:7433", "same-origin", "application/json", http.StatusOK},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest("POST", "http://127.0.0.1:7433/threads/t-csrf/run", strings.NewReader(`{"input":{"count":1}}`))
			if tc.origin != "" {
				req.Header.Set("Origin", tc.origin)
			}
			if tc.sfs != "" {
				req.Header.Set("Sec-Fetch-Site", tc.sfs)
			}
			if tc.ct != "" {
				req.Header.Set("Content-Type", tc.ct)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("status=%d want=%d body=%s", rec.Code, tc.want, rec.Body.String())
			}
		})
	}
}
