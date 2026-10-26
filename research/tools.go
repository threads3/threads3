package research

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/threads3/framework/internal/htmltext"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/threads3/framework/tool"
)

// Config configures the research tools.
type Config struct {
	// Dir is the notebook directory, relative to the call's workspace
	// (default "research").
	Dir string
	// Corpus is the local document root searched by the default
	// Searcher and readable as corpus:<path>; empty disables it.
	Corpus string
	// AllowFetch permits http(s) locators in research_fetch.
	AllowFetch bool
	// Searcher overrides search (default: CorpusSearcher over Corpus).
	Searcher Searcher
	// HTTPClient fetches URLs (default http.DefaultClient).
	HTTPClient *http.Client
	// Now supplies timestamps (default time.Now).
	Now func() time.Time
}

const (
	fetchMax = 2 << 20
	pageSize = 8 << 10
)

func (cfg Config) dir(c tool.Call) string {
	d := cfg.Dir
	if d == "" {
		d = "research"
	}
	if filepath.IsAbs(d) {
		return d
	}
	return filepath.Join(c.Workdir, d)
}

func (cfg Config) now() time.Time {
	if cfg.Now != nil {
		return cfg.Now()
	}
	return time.Now()
}

func ok(s string) tool.Result { return tool.TextResult(s, false) }
func fail(format string, a ...any) tool.Result {
	return tool.TextResult(fmt.Sprintf(format, a...), true)
}

func schema(props, required string) json.RawMessage {
	return json.RawMessage(`{"type":"object","properties":{` + props + `},"required":[` + required + `],"additionalProperties":false}`)
}

// ToolNames lists the research tools in registration order.
func ToolNames() []string {
	return []string{"research_status", "research_search", "research_fetch", "research_read",
		"research_add_evidence", "research_add_claim", "research_write_report", "research_check"}
}

// Tools returns the research tool set.
func Tools(cfg Config) []tool.Tool {
	if cfg.Searcher == nil && cfg.Corpus != "" {
		cfg.Searcher = CorpusSearcher{Root: cfg.Corpus}
	}
	return []tool.Tool{
		tool.Func(tool.Spec{Name: "research_status", Version: "1", Effect: tool.EffectReadOnly,
			Description: "Summarize the research notebook (sources, evidence, claims, report). Call this first: earlier research in this workspace is reused.",
			InputSchema: schema(``, ``)}, cfg.status),
		tool.Func(tool.Spec{Name: "research_search", Version: "1", Effect: tool.EffectReadOnly,
			Description: "Search for candidate sources. Returns locators to pass to research_fetch.",
			InputSchema: schema(`"query":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":20}`, `"query"`)}, cfg.search),
		tool.Func(tool.Spec{Name: "research_fetch", Version: "1", Effect: tool.EffectReadOnly,
			Description: "Retrieve a source by locator (corpus:<path> or an http(s) URL when fetching is enabled), register it as S#, and return its first page of text.",
			InputSchema: schema(`"locator":{"type":"string"}`, `"locator"`)}, cfg.fetch),
		tool.Func(tool.Spec{Name: "research_read", Version: "1", Effect: tool.EffectReadOnly,
			Description: "Read a registered source's text by page (offset in bytes, 8 KiB pages).",
			InputSchema: schema(`"source_id":{"type":"string"},"offset":{"type":"integer","minimum":0}`, `"source_id"`)}, cfg.read),
		tool.Func(tool.Spec{Name: "research_add_evidence", Version: "1", Effect: tool.EffectWorkspaceWrite,
			Description: "Record a VERBATIM quote (>= 3 words, copied exactly from the source) as evidence E#. Fails if the quote is not in the source.",
			InputSchema: schema(`"source_id":{"type":"string"},"quote":{"type":"string"}`, `"source_id","quote"`)}, cfg.addEvidence),
		tool.Func(tool.Spec{Name: "research_add_claim", Version: "1", Effect: tool.EffectWorkspaceWrite,
			Description: "Record a claim C#. status: supported (>= 1 evidence), contested (evidence from >= 2 sources that disagree), unverified (no reliable evidence — must be flagged in the report).",
			InputSchema: schema(`"text":{"type":"string"},"evidence_ids":{"type":"array","items":{"type":"string"}},"status":{"type":"string","enum":["supported","contested","unverified"]}`, `"text","status"`)}, cfg.addClaim),
		tool.Func(tool.Spec{Name: "research_write_report", Version: "1", Effect: tool.EffectWorkspaceWrite,
			Description: "Save report.md (Markdown). Cite with [C#], [E#] or [S#]; every claim must be cited, contested claims explained in their paragraph, unverified claims flagged. A Sources/Evidence/Claims index is appended automatically. Returns the check result.",
			InputSchema: schema(`"markdown":{"type":"string"}`, `"markdown"`)}, cfg.writeReport),
		tool.Func(tool.Spec{Name: "research_check", Version: "1", Effect: tool.EffectReadOnly,
			Description: "Validate the report and notebook; returns PASS or a list of problems to fix.",
			InputSchema: schema(``, ``)}, cfg.check),
	}
}

func (cfg Config) status(ctx context.Context, c tool.Call) (tool.Result, error) {
	dir := cfg.dir(c)
	nb, err := Load(dir)
	if err != nil {
		return fail("%v", err), nil
	}
	var b strings.Builder
	fmt.Fprintf(&b, "notebook %s: %d sources, %d evidence, %d claims\n", dir, len(nb.Sources), len(nb.Evidence), len(nb.Claims))
	for _, s := range nb.Sources {
		fmt.Fprintf(&b, "  [%s] %s (%s, retrieved %s)\n", s.ID, s.Title, s.Locator, s.RetrievedAt.Format("2006-01-02"))
	}
	for _, cl := range nb.Claims {
		fmt.Fprintf(&b, "  [%s] (%s) %s %v\n", cl.ID, cl.Status, cl.Text, cl.EvidenceIDs)
	}
	if body, err := ReportBody(dir); err == nil && strings.TrimSpace(body) != "" {
		fmt.Fprintf(&b, "report.md exists (%d chars)\n", len(body))
	} else {
		b.WriteString("no report yet\n")
	}
	return ok(b.String()), nil
}

func (cfg Config) search(ctx context.Context, c tool.Call) (tool.Result, error) {
	var a struct {
		Query string `json:"query"`
		Limit int    `json:"limit"`
	}
	json.Unmarshal(c.Input, &a)
	if cfg.Searcher == nil {
		return fail("no search backend configured (set a corpus or a search service)"), nil
	}
	if a.Limit == 0 {
		a.Limit = 8
	}
	hits, err := cfg.Searcher.Search(ctx, a.Query, a.Limit)
	if err != nil {
		return fail("search: %v", err), nil
	}
	if len(hits) == 0 {
		return ok("no results"), nil
	}
	var b strings.Builder
	for _, h := range hits {
		fmt.Fprintf(&b, "- %s | %s\n  %s\n", h.Locator, h.Title, h.Snippet)
	}
	return ok(b.String()), nil
}

func (cfg Config) retrieve(ctx context.Context, locator string) (title string, text []byte, err error) {
	switch {
	case strings.HasPrefix(locator, "corpus:"):
		if cfg.Corpus == "" {
			return "", nil, fmt.Errorf("no corpus configured")
		}
		rel := filepath.Clean(strings.TrimPrefix(locator, "corpus:"))
		if filepath.IsAbs(rel) || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return "", nil, fmt.Errorf("locator escapes the corpus")
		}
		root, err := filepath.EvalSymlinks(cfg.Corpus)
		if err != nil {
			return "", nil, err
		}
		p, err := filepath.EvalSymlinks(filepath.Join(root, rel))
		if err != nil {
			return "", nil, err
		}
		if !strings.HasPrefix(p, root+string(filepath.Separator)) {
			return "", nil, fmt.Errorf("locator escapes the corpus")
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return "", nil, err
		}
		if len(b) > fetchMax {
			b = b[:fetchMax]
		}
		return firstLine(string(b)), b, nil
	case strings.HasPrefix(locator, "http://") || strings.HasPrefix(locator, "https://"):
		if !cfg.AllowFetch {
			return "", nil, fmt.Errorf("web fetching is disabled; only corpus: locators are available")
		}
		hc := cfg.HTTPClient
		if hc == nil {
			hc = http.DefaultClient
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, locator, nil)
		if err != nil {
			return "", nil, err
		}
		req.Header.Set("User-Agent", "threads3-research/0.1")
		resp, err := hc.Do(req)
		if err != nil {
			return "", nil, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			return "", nil, fmt.Errorf("HTTP %d", resp.StatusCode)
		}
		raw, err := io.ReadAll(io.LimitReader(resp.Body, fetchMax))
		if err != nil {
			return "", nil, err
		}
		if strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "html") {
			t, body := htmltext.Convert(string(raw))
			return t, []byte(body), nil
		}
		return firstLine(string(raw)), raw, nil
	}
	return "", nil, fmt.Errorf("unsupported locator %q", locator)
}

func page(text []byte, offset int) string {
	if offset >= len(text) {
		return fmt.Sprintf("[end of source: %d bytes]", len(text))
	}
	end := offset + pageSize
	if end > len(text) {
		end = len(text)
	}
	out := string(text[offset:end])
	if end < len(text) {
		out += fmt.Sprintf("\n[... %d more bytes; research_read with offset=%d]", len(text)-end, end)
	}
	return out
}

func (cfg Config) fetch(ctx context.Context, c tool.Call) (tool.Result, error) {
	var a struct {
		Locator string `json:"locator"`
	}
	json.Unmarshal(c.Input, &a)
	title, text, err := cfg.retrieve(ctx, a.Locator)
	if err != nil {
		return fail("fetch %s: %v", a.Locator, err), nil
	}
	dir := cfg.dir(c)
	defer lockDir(dir)()
	nb, err := Load(dir)
	if err != nil {
		return fail("%v", err), nil
	}
	s, isNew, err := nb.AddSource(dir, a.Locator, title, text, cfg.now())
	if err != nil {
		return fail("%v", err), nil
	}
	if err := nb.Save(dir); err != nil {
		return fail("%v", err), nil
	}
	state := "registered"
	if !isNew {
		state = "already registered (unchanged)"
	}
	return ok(fmt.Sprintf("[%s] %s — %s (%d bytes)\n\n%s", s.ID, state, s.Title, s.Bytes, page(text, 0))), nil
}

func (cfg Config) read(ctx context.Context, c tool.Call) (tool.Result, error) {
	var a struct {
		SourceID string `json:"source_id"`
		Offset   int    `json:"offset"`
	}
	json.Unmarshal(c.Input, &a)
	text, err := SourceText(cfg.dir(c), a.SourceID)
	if err != nil {
		return fail("read %s: %v", a.SourceID, err), nil
	}
	return ok(page(text, a.Offset)), nil
}

func (cfg Config) mutate(c tool.Call, fn func(dir string, nb *Notebook) (string, error)) (tool.Result, error) {
	dir := cfg.dir(c)
	defer lockDir(dir)()
	nb, err := Load(dir)
	if err != nil {
		return fail("%v", err), nil
	}
	msg, err := fn(dir, nb)
	if err != nil {
		return fail("%v", err), nil
	}
	if err := nb.Save(dir); err != nil {
		return fail("%v", err), nil
	}
	return ok(msg), nil
}

func (cfg Config) addEvidence(ctx context.Context, c tool.Call) (tool.Result, error) {
	var a struct {
		SourceID string `json:"source_id"`
		Quote    string `json:"quote"`
	}
	json.Unmarshal(c.Input, &a)
	return cfg.mutate(c, func(dir string, nb *Notebook) (string, error) {
		e, err := nb.AddEvidence(dir, a.SourceID, a.Quote)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("[%s] from %s line %d", e.ID, e.SourceID, e.Line), nil
	})
}

func (cfg Config) addClaim(ctx context.Context, c tool.Call) (tool.Result, error) {
	var a struct {
		Text        string   `json:"text"`
		EvidenceIDs []string `json:"evidence_ids"`
		Status      string   `json:"status"`
	}
	json.Unmarshal(c.Input, &a)
	return cfg.mutate(c, func(dir string, nb *Notebook) (string, error) {
		cl, err := nb.AddClaim(a.Text, a.EvidenceIDs, a.Status)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("[%s] %s", cl.ID, cl.Status), nil
	})
}

func (cfg Config) writeReport(ctx context.Context, c tool.Call) (tool.Result, error) {
	var a struct {
		Markdown string `json:"markdown"`
	}
	json.Unmarshal(c.Input, &a)
	res, err := cfg.mutate(c, func(dir string, nb *Notebook) (string, error) {
		if err := WriteReport(dir, a.Markdown, nb); err != nil {
			return "", err
		}
		return "report.md saved", nil
	})
	if err != nil || res.IsError {
		return res, err
	}
	chk, _ := cfg.check(ctx, c)
	return tool.TextResult("report.md saved. check: "+chk.Content[0].Text, chk.IsError), nil
}

func (cfg Config) check(ctx context.Context, c tool.Call) (tool.Result, error) {
	probs, err := Check(cfg.dir(c))
	if err != nil {
		return fail("%v", err), nil
	}
	if len(probs) == 0 {
		return ok("PASS"), nil
	}
	return fail("%d problem(s):\n- %s", len(probs), strings.Join(probs, "\n- ")), nil
}
