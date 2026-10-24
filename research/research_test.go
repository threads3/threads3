package research

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/threads3/framework/tool"
)

func corpus(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	files := map[string]string{
		"a.md":  "# Bridge report A\nThe bridge opened in 1932 after six years\nof construction.\n",
		"b.md":  "# Bridge report B\nRecords show the bridge opened in 1931.\n",
		"c.txt": "Unrelated notes about apples.\n",
	}
	for n, body := range files {
		if err := os.WriteFile(filepath.Join(dir, n), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

type env struct {
	t     *testing.T
	tools map[string]tool.Tool
	ws    string
}

func newEnv(t *testing.T, cfg Config) *env {
	e := &env{t: t, tools: map[string]tool.Tool{}, ws: t.TempDir()}
	for _, tl := range Tools(cfg) {
		e.tools[tl.Spec().Name] = tl
	}
	return e
}

func (e *env) call(name string, in any) tool.Result {
	e.t.Helper()
	b, _ := json.Marshal(in)
	tl := e.tools[name]
	if err := tool.Validate(tl.Spec(), b); err != nil {
		e.t.Fatalf("%s input invalid: %v", name, err)
	}
	r, err := tl.Execute(context.Background(), tool.Call{Workdir: e.ws, Input: b})
	if err != nil {
		e.t.Fatalf("%s: %v", name, err)
	}
	return r
}

func text(r tool.Result) string { return r.Content[0].Text }

func TestResearchFlow(t *testing.T) {
	e := newEnv(t, Config{Corpus: corpus(t)})
	if r := e.call("research_search", map[string]any{"query": "bridge opened"}); !strings.Contains(text(r), "corpus:a.md") ||
		strings.Contains(text(r), "c.txt") {
		t.Fatalf("search: %s", text(r))
	}
	if r := e.call("research_fetch", map[string]any{"locator": "corpus:a.md"}); r.IsError || !strings.HasPrefix(text(r), "[S1] registered") {
		t.Fatalf("fetch: %s", text(r))
	}
	e.call("research_fetch", map[string]any{"locator": "corpus:b.md"})
	// Re-fetching unchanged content reuses the source (incremental).
	if r := e.call("research_fetch", map[string]any{"locator": "corpus:a.md"}); !strings.Contains(text(r), "[S1] already registered") {
		t.Fatalf("refetch: %s", text(r))
	}
	// Whitespace-tolerant verbatim quote across a line break.
	r := e.call("research_add_evidence", map[string]any{"source_id": "S1", "quote": "opened in 1932 after six years of construction"})
	if r.IsError || !strings.Contains(text(r), "[E1] from S1 line 2") {
		t.Fatalf("evidence: %s", text(r))
	}
	// Fabricated quote rejected.
	if r := e.call("research_add_evidence", map[string]any{"source_id": "S1", "quote": "opened in 1933 with fanfare"}); !r.IsError {
		t.Fatal("fabricated quote accepted")
	}
	e.call("research_add_evidence", map[string]any{"source_id": "S2", "quote": "the bridge opened in 1931"})
	// Contested needs two different sources.
	if r := e.call("research_add_claim", map[string]any{"text": "x", "evidence_ids": []string{"E1"}, "status": "contested"}); !r.IsError {
		t.Fatal("contested with one source accepted")
	}
	e.call("research_add_claim", map[string]any{"text": "The opening year is disputed (1931 vs 1932).", "evidence_ids": []string{"E1", "E2"}, "status": "contested"})
	e.call("research_add_claim", map[string]any{"text": "The architect is unknown from these sources.", "status": "unverified"})

	// Report missing the conflict explanation and the unverified flag.
	r = e.call("research_write_report", map[string]any{"markdown": "# Bridge\n\nIt opened in 1931 or 1932 [C1].\n"})
	if !r.IsError || !strings.Contains(text(r), "explain the conflict") || !strings.Contains(text(r), "unverified claim C2") {
		t.Fatalf("expected check problems: %s", text(r))
	}
	// Citing a nonexistent id is reported.
	r = e.call("research_write_report", map[string]any{"markdown": "Sources disagree on the year [C1]. Architect unknown [C2]. See [E9]."})
	if !r.IsError || !strings.Contains(text(r), "[E9]") {
		t.Fatalf("dangling citation not caught: %s", text(r))
	}
	r = e.call("research_write_report", map[string]any{"markdown": "# Bridge\n\nSources disagree on the opening year: 1932 [E1] versus 1931 [E2] [C1].\n\nThe architect could not be verified [C2].\n"})
	if r.IsError {
		t.Fatalf("valid report rejected: %s", text(r))
	}
	report, _ := os.ReadFile(filepath.Join(e.ws, "research", "report.md"))
	if !strings.Contains(string(report), "## Sources") || !strings.Contains(string(report), "[E2] S2 line 2") {
		t.Fatalf("index missing:\n%s", report)
	}
	// Rewriting the report replaces (not duplicates) the index.
	e.call("research_write_report", map[string]any{"markdown": string(report)})
	report2, _ := os.ReadFile(filepath.Join(e.ws, "research", "report.md"))
	if strings.Count(string(report2), "## Sources") != 1 {
		t.Fatal("index duplicated on rewrite")
	}
	if r := e.call("research_check", map[string]any{}); r.IsError {
		t.Fatalf("check: %s", text(r))
	}
	// Tampering with a stored source is detected.
	os.WriteFile(filepath.Join(e.ws, "research", "sources", "S1.txt"), []byte("changed"), 0o644)
	if r := e.call("research_check", map[string]any{}); !r.IsError || !strings.Contains(text(r), "content changed") {
		t.Fatalf("tamper not detected: %s", text(r))
	}
	if r := e.call("research_status", map[string]any{}); !strings.Contains(text(r), "2 sources, 2 evidence, 2 claims") {
		t.Fatalf("status: %s", text(r))
	}
}

func TestFetchBoundaries(t *testing.T) {
	root := corpus(t)
	e := newEnv(t, Config{Corpus: root})
	for _, loc := range []string{"corpus:../x", "corpus:/etc/passwd", "file:///etc/passwd"} {
		if r := e.call("research_fetch", map[string]any{"locator": loc}); !r.IsError {
			t.Fatalf("%s accepted", loc)
		}
	}
	outside := t.TempDir()
	os.WriteFile(filepath.Join(outside, "secret.txt"), []byte("secret"), 0o644)
	if err := os.Symlink(filepath.Join(outside, "secret.txt"), filepath.Join(root, "link.txt")); err == nil {
		if r := e.call("research_fetch", map[string]any{"locator": "corpus:link.txt"}); !r.IsError {
			t.Fatal("symlink escape accepted")
		}
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.Write([]byte(`<html><head><title>T &amp; Co</title><script>evil()</script></head><body><p>Hello <b>world</b> one two</p></body></html>`))
	}))
	defer srv.Close()
	if r := e.call("research_fetch", map[string]any{"locator": srv.URL}); !r.IsError || !strings.Contains(text(r), "disabled") {
		t.Fatalf("fetch without AllowFetch: %s", text(r))
	}
	e2 := newEnv(t, Config{AllowFetch: true})
	r := e2.call("research_fetch", map[string]any{"locator": srv.URL})
	if r.IsError || !strings.Contains(text(r), "T & Co") || !strings.Contains(text(r), "Hello world one two") || strings.Contains(text(r), "evil") {
		t.Fatalf("html fetch: %s", text(r))
	}
}

func TestSearXNG(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("format") != "json" || r.URL.Query().Get("q") != "go lang" {
			http.Error(w, "bad", 400)
			return
		}
		w.Write([]byte(`{"results":[{"url":"https://go.dev","title":"Go","content":"The Go language"}]}`))
	}))
	defer srv.Close()
	hits, err := SearXNG{BaseURL: srv.URL}.Search(context.Background(), "go lang", 5)
	if err != nil || len(hits) != 1 || hits[0].Locator != "https://go.dev" {
		t.Fatalf("hits=%v err=%v", hits, err)
	}
}
