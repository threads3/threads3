package serve

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/agent/contextplan"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

func devServer(t *testing.T) (*Server, *agent.Agent) {
	t.Helper()
	store := log.NewMemory()
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(fake.Reply("hello"), fake.Reply("again")), Store: store, RequestLog: true})
	if err != nil {
		t.Fatal(err)
	}
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return a, nil })
	s, err := New(Config{Agents: reg, Store: store, Workers: 1, Surfaces: []Surface{SurfaceDev}, DevWrite: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s, a
}

func devGet(t *testing.T, h http.Handler, path string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest("GET", path, nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestDevEndpointsRequireOptIn(t *testing.T) {
	s, _ := testServer(t)
	w := devGet(t, s.Handler(), "/v1/dev/threads")
	if w.Code != 404 {
		t.Fatalf("default dev status %d", w.Code)
	}
}

func TestDevThreadsTreeContextModelIOAndUsage(t *testing.T) {
	s, _ := devServer(t)
	h := s.Handler()
	th, err := s.cfg.Store.Create(t.Context(), log.Header{ID: "dev-thread", Meta: map[string]string{"agent": "tester"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := th.Close(); err != nil {
		t.Fatal(err)
	}
	a, err := s.agent(t.Context(), "tester")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(t.Context(), "dev-thread", agent.Prompt("hi")); err != nil {
		t.Fatal(err)
	}
	w := devGet(t, h, "/v1/dev/threads")
	if w.Code != 200 || !strings.Contains(w.Body.String(), "dev-thread") {
		t.Fatalf("threads %d %s", w.Code, w.Body)
	}
	w = devGet(t, h, "/v1/dev/threads/dev-thread/tree")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"active":true`) || !strings.Contains(w.Body.String(), `"type":"message"`) {
		t.Fatalf("tree %d %s", w.Code, w.Body)
	}
	w = devGet(t, h, "/v1/dev/threads/dev-thread/context")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"messages"`) || !strings.Contains(w.Body.String(), `"tokens"`) {
		t.Fatalf("context %d %s", w.Code, w.Body)
	}
	w = devGet(t, h, "/v1/dev/threads/dev-thread/timeline")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"kind":"step"`) {
		t.Fatalf("timeline %d %s", w.Code, w.Body)
	}
	w = devGet(t, h, "/v1/dev/threads/dev-thread/model-io")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"exchanges"`) || !strings.Contains(w.Body.String(), `"request"`) {
		t.Fatalf("model io %d %s", w.Code, w.Body)
	}
	w = devGet(t, h, "/v1/dev/threads/dev-thread/usage")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"total"`) {
		t.Fatalf("usage %d %s", w.Code, w.Body)
	}
}

func TestDevWriteGateAndFork(t *testing.T) {
	s, _ := devServer(t)
	h := s.Handler()
	a, err := s.agent(t.Context(), "tester")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(t.Context(), "", agent.Prompt("hi")); err != nil {
		t.Fatal(err)
	}
	infos, err := s.cfg.Store.List(t.Context())
	if err != nil || len(infos) == 0 {
		t.Fatalf("list %v %d", err, len(infos))
	}
	thread := infos[0].Header.ID
	body := strings.NewReader(`{"id":"forked"}`)
	r := httptest.NewRequest("POST", "/v1/dev/threads/"+thread+"/fork", body)
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 201 || !strings.Contains(w.Body.String(), "forked") {
		t.Fatalf("fork %d %s", w.Code, w.Body)
	}
	s.cfg.DevWrite = false
	r = httptest.NewRequest("POST", "/v1/dev/threads/"+thread+"/fork", strings.NewReader(`{"id":"blocked"}`))
	r.Header.Set("Content-Type", "application/json")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 403 {
		t.Fatalf("blocked fork %d %s", w.Code, w.Body)
	}
}

func TestDevEndpointsEnforceTenantNamespace(t *testing.T) {
	store := log.NewMemory()
	h, err := store.Create(t.Context(), log.Header{ID: "tenant-a/user-a/dev-thread", Meta: map[string]string{"agent": "tester"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	h, err = store.Create(t.Context(), log.Header{ID: "tenant-b/user-b/other-thread", Meta: map[string]string{"agent": "tester"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := New(Config{
		Agents: NewRegistry(),
		Store:  store,
		Auth: BearerAuth(map[string]Principal{
			"user-token":  {Tenant: "tenant-a", User: "user-a", Scopes: []string{ScopeRead}},
			"other-token": {Tenant: "tenant-b", User: "user-b", Scopes: []string{ScopeRead}},
			"admin-token": {Tenant: "tenant-a", User: "admin", Scopes: []string{ScopeRead, ScopeAdmin}},
		}),
		Workers:  1,
		Surfaces: []Surface{SurfaceDev},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()

	path := "/v1/dev/threads/" + url.PathEscape("tenant-a/user-a/dev-thread") + "/tree"
	req, _ := http.NewRequest("GET", ts.URL+path, nil)
	req.Header.Set("Authorization", "Bearer user-token")
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("own tenant status %d", resp.StatusCode)
	}

	req, _ = http.NewRequest("GET", ts.URL+path, nil)
	req.Header.Set("Authorization", "Bearer other-token")
	resp, err = ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != 404 {
		t.Fatalf("other tenant status %d", resp.StatusCode)
	}

	req, _ = http.NewRequest("GET", ts.URL+"/v1/dev/threads", nil)
	req.Header.Set("Authorization", "Bearer admin-token")
	resp, err = ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("admin list status %d", resp.StatusCode)
	}
	if strings.Contains(string(body), "tenant-b/") {
		t.Fatalf("tenant admin list leaks another tenant: %s", body)
	}
}

func TestDevUsageCountsGeneratedAndAuxiliaryCalls(t *testing.T) {
	usage := func(in, out int64) *schema.Usage {
		return &schema.Usage{InputTokens: in, OutputTokens: out, Known: true}
	}
	msg := func(text string, u *schema.Usage) *schema.Message {
		return &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: text}}, Usage: u}
	}
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: msg("one", usage(5, 2))},
		{Message: msg("two", usage(7, 3))},
	}})
	store := log.NewMemory()
	mw := agent.MiddlewareFuncs("usage-reporter", agent.MiddlewareOptions{WrapModel: func(next agent.ModelHandler) agent.ModelHandler {
		return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
			resp, err := next(ctx, req)
			if err != nil {
				return nil, err
			}
			ue, err := log.Usage.New(log.UsageData{Kind: "auxiliary", Usage: *usage(11, 1)})
			if err != nil {
				return nil, err
			}
			cp := *resp
			cp.Entries = append(append([]log.Entry(nil), resp.Entries...), ue)
			return &cp, nil
		}
	}})
	a, err := agent.New(agent.Config{Name: "tester", Model: fm, Store: store, Middleware: []agent.Middleware{mw}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(t.Context(), "usage-thread", agent.Prompt("hi")); err != nil {
		t.Fatal(err)
	}
	imported := schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: "imported"}}, Usage: usage(100, 100)}
	if _, err := a.Invoke(t.Context(), "usage-thread", agent.Input{Messages: []schema.Message{imported, {Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "again"}}}}}); err != nil {
		t.Fatal(err)
	}
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return a, nil })
	s, err := New(Config{Agents: reg, Store: store, Workers: 1, Surfaces: []Surface{SurfaceDev}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	w := devGet(t, s.Handler(), "/v1/dev/threads/usage-thread/usage")
	if w.Code != 200 {
		t.Fatalf("usage %d %s", w.Code, w.Body)
	}
	var out struct {
		Total   schema.Usage `json:"total"`
		Unknown int          `json:"unknown_calls"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	// Main calls contribute 5+7 input and 2+3 output. The two auxiliary
	// entries contribute 2*11 input and 2*1 output. The imported assistant's
	// 100/100 historical usage must not be counted as a model call here.
	if out.Total.InputTokens != 34 || out.Total.OutputTokens != 7 || out.Unknown != 0 {
		t.Fatalf("usage total %+v unknown %d", out.Total, out.Unknown)
	}
}

func TestDevUsageReportsCatalogCost(t *testing.T) {
	msg := &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: "one"}}, Usage: &schema.Usage{InputTokens: 1000, OutputTokens: 1000, Known: true}}
	fm := fake.New(fake.Config{Info: model.Info{Provider: "openai", Model: "gpt-5-nano"}, Steps: []fake.Step{{Message: msg}}})
	store := log.NewMemory()
	a, err := agent.New(agent.Config{Name: "tester", Model: fm, Store: store})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(t.Context(), "cost-thread", agent.Prompt("hi")); err != nil {
		t.Fatal(err)
	}
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return a, nil })
	s, err := New(Config{Agents: reg, Store: store, Workers: 1, Surfaces: []Surface{SurfaceDev}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	w := devGet(t, s.Handler(), "/v1/dev/threads/cost-thread/usage")
	var out struct {
		Cost struct {
			USD      float64 `json:"usd"`
			Complete bool    `json:"complete"`
		} `json:"cost"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out.Cost.USD <= 0 || !out.Cost.Complete {
		t.Fatalf("cost %+v body %s", out.Cost, w.Body)
	}
}

func TestDevUsageCountsUnknownProviderUsage(t *testing.T) {
	msg := &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: "one"}}, Usage: &schema.Usage{Known: false}}
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: msg}}})
	store := log.NewMemory()
	a, err := agent.New(agent.Config{Name: "tester", Model: fm, Store: store})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(t.Context(), "unknown-usage-thread", agent.Prompt("hi")); err != nil {
		t.Fatal(err)
	}
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return a, nil })
	s, err := New(Config{Agents: reg, Store: store, Workers: 1, Surfaces: []Surface{SurfaceDev}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	w := devGet(t, s.Handler(), "/v1/dev/threads/unknown-usage-thread/usage")
	var out struct {
		Total   schema.Usage `json:"total"`
		Unknown int          `json:"unknown_calls"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out.Unknown != 1 || out.Total.Known {
		t.Fatalf("unknown usage total %+v count %d", out.Total, out.Unknown)
	}
}

func TestRedactedPreservesLargeIntegers(t *testing.T) {
	v := redacted(map[string]any{"id": int64(9007199254740993)})
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), "9007199254740993") {
		t.Fatalf("large integer rounded: %s", raw)
	}
}

func TestDevTreeRedactsSensitiveFields(t *testing.T) {
	s, _ := devServer(t)
	h, err := s.cfg.Store.Create(t.Context(), log.Header{ID: "secret-thread", Meta: map[string]string{"agent": "tester"}})
	if err != nil {
		t.Fatal(err)
	}
	m := log.Message.MustNew(schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}})
	me, err := h.Append(t.Context(), m)
	if err != nil {
		t.Fatal(err)
	}
	e := log.Label.MustNew(log.LabelData{Target: me[0].ID, Label: "secret"})
	e.Data = json.RawMessage(`{"target":"` + me[0].ID + `","label":"secret","api_key":"sk-test","nested":{"password":"pw"},"text":"ok"}`)
	if _, err := h.Append(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	w := devGet(t, s.Handler(), "/v1/dev/threads/secret-thread/tree")
	if strings.Contains(w.Body.String(), "sk-test") || strings.Contains(w.Body.String(), "pw") || !strings.Contains(w.Body.String(), "[redacted]") {
		t.Fatalf("redaction %s", w.Body)
	}
}

func TestDevContextIncludesLatestPlanAndCacheHitRate(t *testing.T) {
	store := log.NewMemory()
	reply := fake.Reply("hello")
	reply.Message.Usage = &schema.Usage{InputTokens: 70, CacheReadTokens: 20, CacheWriteTokens: 10, OutputTokens: 5, Known: true}
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(reply), Store: store,
		Middleware: []agent.Middleware{contextplan.Middleware(contextplan.Config{})}})
	if err != nil {
		t.Fatal(err)
	}
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return a, nil })
	s, err := New(Config{Agents: reg, Store: store, Workers: 1, Surfaces: []Surface{SurfaceDev}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	if _, err := a.Invoke(t.Context(), "planned", agent.Prompt("hi")); err != nil {
		t.Fatal(err)
	}
	w := devGet(t, s.Handler(), "/v1/dev/threads/planned/context")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"context_plan"`) || !strings.Contains(w.Body.String(), `"total_tokens"`) {
		t.Fatalf("context plan %d %s", w.Code, w.Body)
	}
	w = devGet(t, s.Handler(), "/v1/dev/threads/planned/usage")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"cache_hit_rate":0.2`) || !strings.Contains(w.Body.String(), `"total_input_tokens":100`) {
		t.Fatalf("cache usage %d %s", w.Code, w.Body)
	}
}
