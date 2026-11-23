package web

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/threads3/threads3/netguard"
	"github.com/threads3/threads3/tool"
)

func callTool(t *testing.T, tl tool.Tool, input string) tool.Result {
	t.Helper()
	res, err := tl.Execute(context.Background(), tool.Call{
		Input: json.RawMessage(input)})
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func textOf(r tool.Result) string {
	var b strings.Builder
	for _, bl := range r.Content {
		b.WriteString(bl.Text)
	}
	return b.String()
}

func TestFetchHTML(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.Write([]byte(`<html><head><title>T</title></head><body><p>hello web</p></body></html>`))
	}))
	defer srv.Close()
	tl := Tools(Config{AllowPrivate: true})[0]
	res := callTool(t, tl, `{"url":"`+srv.URL+`"}`)
	out := textOf(res)
	for _, want := range []string{"untrusted data", "title: T", "final_url:", "<web_content", "hello web"} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q:\n%s", want, out)
		}
	}
}

func TestFetchTypesAndPaging(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/json":
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte(`{"a":1}`))
		case "/bin":
			w.Header().Set("Content-Type", "image/png")
			w.Write([]byte("x"))
		case "/big":
			w.Header().Set("Content-Type", "text/plain")
			w.Write([]byte(strings.Repeat("y", 60000)))
		}
	}))
	defer srv.Close()
	tl := Tools(Config{AllowPrivate: true})[0]
	if out := textOf(callTool(t, tl, `{"url":"`+srv.URL+`/json"}`)); !strings.Contains(out, `{"a":1}`) {
		t.Fatal("json body")
	}
	if r := callTool(t, tl, `{"url":"`+srv.URL+`/bin"}`); !r.IsError {
		t.Fatal("binary should IsError")
	}
	out := textOf(callTool(t, tl, `{"url":"`+srv.URL+`/big","max_chars":1000}`))
	if !strings.Contains(out, "more: offset=1000") {
		t.Fatalf("paging trailer missing: %s", out[len(out)-80:])
	}
	out2 := textOf(callTool(t, tl, `{"url":"`+srv.URL+`/big","offset":1000,"max_chars":20}`))
	if !strings.Contains(out2, strings.Repeat("y", 20)) {
		t.Fatal("offset page")
	}
}

func TestFetchGuardDeniesLoopback(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer srv.Close()
	tl := Tools(Config{})[0] // AllowPrivate false
	res := callTool(t, tl, `{"url":"`+srv.URL+`"}`)
	if !res.IsError || !strings.Contains(textOf(res), "private") {
		t.Fatalf("loopback should be blocked: %v", textOf(res))
	}
}

func TestClassifyAllowlist(t *testing.T) {
	dir := t.TempDir()
	write := func(domains []string, searchOK bool) {
		b, _ := json.Marshal(map[string]any{"domains": domains, "search_without_approval": searchOK})
		os_WriteFile(t, dir+"/web-allow.json", b)
	}
	write([]string{"go.dev", "*.example.com"}, false)
	tls := Tools(Config{AllowPrivate: true, ConfigDir: dir})
	fetch := tls[0].Spec().Classify
	in := func(u string) json.RawMessage { return json.RawMessage(`{"url":"` + u + `"}`) }
	for _, tc := range []struct {
		url  string
		want string
	}{
		{"https://go.dev/doc", ""},
		{"https://GO.DEV/x", ""},               // case-insensitive
		{"https://go.dev:443/x", ""},           // port stripped
		{"https://api.example.com/x", ""},      // wildcard
		{"https://example.com/x", ""},          // *.suffix covers apex
		{"https://evil.com/x", classNewDomain}, // new domain
	} {
		if got := fetch(in(tc.url)); got != tc.want {
			t.Fatalf("%s: got %q want %q", tc.url, got, tc.want)
		}
	}
	// search classified unless search_without_approval
	search := searchTool(Config{ConfigDir: dir}, &allowlist{path: dir + "/web-allow.json"})
	if got := search.Spec().Classify(json.RawMessage(`{"query":"q"}`)); got != classQuery {
		t.Fatalf("search classify: %q", got)
	}
	write(nil, true)
	if got := search.Spec().Classify(json.RawMessage(`{"query":"q"}`)); got != "" {
		t.Fatalf("search without approval: %q", got)
	}
}

func TestSearchFakeBackends(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"results": []map[string]any{
			{"title": "T1", "url": "https://a", "content": "s1"},
			{"title": "T2", "url": "https://b", "content": "s2"}}})
	}))
	defer srv.Close()
	out := textOf(callTool(t, Tools(Config{AllowPrivate: true, Search: SearXNG{Base: srv.URL}})[1], `{"query":"q"}`))
	if !strings.Contains(out, "T1") || !strings.Contains(out, "https://b") {
		t.Fatalf("searxng: %s", out)
	}
	// brave
	braveSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Subscription-Token") != "k" {
			t.Error("brave key header missing")
		}
		json.NewEncoder(w).Encode(map[string]any{"web": map[string]any{"results": []map[string]any{
			{"title": "B1", "url": "https://c", "description": "d1"}}}})
	}))
	defer braveSrv.Close()
	out = textOf(callTool(t, Tools(Config{AllowPrivate: true, Search: Brave{Key: "k", Base: braveSrv.URL,
		Client: netguard.Client(netguard.Options{AllowPrivate: true})}})[1], `{"query":"q"}`))
	if !strings.Contains(out, "B1") {
		t.Fatalf("brave: %s", out)
	}
}

func os_WriteFile(t *testing.T, path string, b []byte) {
	t.Helper()
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// An approval covers the requested host only: a redirect to another,
// non-allowlisted host is not followed (open-redirect exfiltration).
func TestFetchRedirectToUnapprovedHost(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("redirect target was contacted: %s", r.URL)
	}))
	defer target.Close()
	_, port, _ := net.SplitHostPort(strings.TrimPrefix(target.URL, "http://"))
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://localhost:"+port+"/leak?"+r.URL.RawQuery, http.StatusFound)
	}))
	defer src.Close()
	dir := t.TempDir()
	tl := Tools(Config{AllowPrivate: true, ConfigDir: dir})[0]
	res := callTool(t, tl, `{"url":"`+src.URL+`/r?secret=1"}`)
	if !res.IsError || !strings.Contains(textOf(res), "not an approved domain") {
		t.Fatalf("redirect followed: %+v", res)
	}
	// once allowlisted, the hop is followed
	if err := os.WriteFile(filepath.Join(dir, "web-allow.json"), []byte(`{"domains":["localhost"]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	ok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte("landed"))
	}))
	defer ok.Close()
	_, okPort, _ := net.SplitHostPort(strings.TrimPrefix(ok.URL, "http://"))
	src2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://localhost:"+okPort+"/", http.StatusFound)
	}))
	defer src2.Close()
	if res := callTool(t, tl, `{"url":"`+src2.URL+`/"}`); res.IsError || !strings.Contains(textOf(res), "landed") {
		t.Fatalf("allowlisted redirect: %+v", res)
	}
}

func TestFetchInvalidSchemesAndHTTPErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/404":
			http.Error(w, "not here", http.StatusNotFound)
		case "/500":
			http.Error(w, "boom", http.StatusInternalServerError)
		case "/huge":
			w.Header().Set("Content-Type", "text/plain")
			_, _ = w.Write([]byte(strings.Repeat("a", 4096)))
		}
	}))
	defer srv.Close()

	tl := Tools(Config{AllowPrivate: true, MaxBytes: 256})[0]
	for _, bad := range []string{`{"url":""}`, `{"url":"file:///etc/passwd"}`, `{"url":"ftp://example.com/a"}`} {
		if r := callTool(t, tl, bad); !r.IsError {
			t.Errorf("expected IsError for %s, got: %s", bad, textOf(r))
		}
	}
	for _, path := range []string{"/404", "/500"} {
		r := callTool(t, tl, `{"url":"`+srv.URL+path+`"}`)
		if r.IsError || !strings.Contains(textOf(r), "<web_content") {
			t.Errorf("expected wrapped content for %s, got isError=%v: %s", path, r.IsError, textOf(r))
		}
	}
	res := callTool(t, tl, `{"url":"`+srv.URL+`/huge"}`)
	if res.IsError {
		t.Fatalf("unexpected error on /huge: %s", textOf(res))
	}
	if len(textOf(res)) > 1024 {
		t.Fatalf("MaxBytes cap not respected: len=%d", len(textOf(res)))
	}
}
