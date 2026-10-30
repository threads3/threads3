package mcp

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/threads3/framework/internal/mcptest"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

func TestMain(m *testing.M) {
	if mcptest.RunStdioIfRequested() {
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// stdioCfg builds a ServerConfig re-executing this test binary as the
// fake stdio server.
func stdioCfg(name string) ServerConfig {
	return ServerConfig{
		Name:    name,
		Command: os.Args[0],
		Args:    []string{"-test.run=TestMCPHelperProcess"},
		Env:     map[string]string{},
	}
}

func stdioOpts(env ...string) Options {
	return Options{
		Env: append(os.Environ(), env...),
		// Generous: the helper is a re-exec of the (race) test binary and
		// can start slowly under a loaded full-suite run; fakes that do
		// not speak server/discover answer -32601 immediately anyway.
		ProbeTimeout: 5 * time.Second,
	}
}

func connectStdio(t *testing.T, era mcptest.Era, env ...string) *Server {
	t.Helper()
	cfg := stdioCfg("test-" + string(era))
	opts := stdioOpts(append(mcptest.StdioEnv(era), env...)...)
	srv, err := Connect(context.Background(), cfg, opts)
	if err != nil {
		t.Fatalf("connect stdio %s: %v", era, err)
	}
	t.Cleanup(srv.Close)
	return srv
}

func connectHTTP(t *testing.T, fake *mcptest.Server) *Server {
	t.Helper()
	hs := httptest.NewServer(fake.Handler())
	t.Cleanup(hs.Close)
	srv, err := Connect(context.Background(),
		ServerConfig{Name: "http-" + string(fake.Era), URL: hs.URL},
		Options{ProbeTimeout: time.Second})
	if err != nil {
		t.Fatalf("connect http %s: %v", fake.Era, err)
	}
	t.Cleanup(srv.Close)
	return srv
}

func textOf(r tool.Result) string {
	var b strings.Builder
	for _, blk := range r.Content {
		b.WriteString(blk.Text)
	}
	return b.String()
}

func TestStdioModern(t *testing.T) {
	srv := connectStdio(t, mcptest.Modern)
	if srv.Era() != EraModern || srv.Version() != ProtoModern {
		t.Fatalf("era=%s version=%s", srv.Era(), srv.Version())
	}
	if srv.ToolCount() != len(mcptest.DefaultTools) {
		t.Fatalf("tools=%d", srv.ToolCount())
	}
	res, err := srv.CallTool(context.Background(), "echo", map[string]any{"x": 1})
	if err != nil {
		t.Fatal(err)
	}
	if got := textOf(res); !strings.Contains(got, `"x":1`) {
		t.Fatalf("result: %q", got)
	}
}

func TestStdioLegacy(t *testing.T) {
	srv := connectStdio(t, mcptest.Legacy)
	if srv.Era() != EraLegacy || srv.Version() != ProtoLegacy {
		t.Fatalf("era=%s version=%s", srv.Era(), srv.Version())
	}
	res, err := srv.CallTool(context.Background(), "ping", nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.IsError {
		t.Fatalf("unexpected error result: %q", textOf(res))
	}
}

func TestHTTPModern(t *testing.T) {
	srv := connectHTTP(t, &mcptest.Server{Era: mcptest.Modern})
	if srv.Era() != EraModern {
		t.Fatalf("era=%s", srv.Era())
	}
	res, err := srv.CallTool(context.Background(), "echo", map[string]any{"a": "b"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(textOf(res), `"a":"b"`) {
		t.Fatalf("result: %q", textOf(res))
	}
}

func TestHTTPLegacy(t *testing.T) {
	fake := &mcptest.Server{Era: mcptest.Legacy, SessionRequired: true}
	srv := connectHTTP(t, fake)
	if srv.Era() != EraLegacy {
		t.Fatalf("era=%s", srv.Era())
	}
	res, err := srv.CallTool(context.Background(), "echo", map[string]any{"n": 2})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(textOf(res), `"n":2`) {
		t.Fatalf("result: %q", textOf(res))
	}
}

func TestHTTPModernHeaders(t *testing.T) {
	var seen struct {
		proto, method, name, accept string
	}
	fake := &mcptest.Server{Era: mcptest.Modern}
	var orig http.Handler = fake.Handler()
	fakeHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Mcp-Method") == "tools/call" {
			seen.proto = r.Header.Get("MCP-Protocol-Version")
			seen.method = r.Header.Get("Mcp-Method")
			seen.name = r.Header.Get("Mcp-Name")
			seen.accept = r.Header.Get("Accept")
		}
		orig.ServeHTTP(w, r)
	})
	hs := httptest.NewServer(fakeHandler)
	defer hs.Close()
	srv, err := Connect(context.Background(),
		ServerConfig{Name: "h", URL: hs.URL}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	if _, err := srv.CallTool(context.Background(), "ping", nil); err != nil {
		t.Fatal(err)
	}
	if seen.proto != ProtoModern || seen.method != "tools/call" || seen.name != "ping" {
		t.Fatalf("headers: %+v", seen)
	}
	if !strings.Contains(seen.accept, "text/event-stream") ||
		!strings.Contains(seen.accept, "application/json") {
		t.Fatalf("accept: %q", seen.accept)
	}
}

func TestModernMetaOnEveryRequest(t *testing.T) {
	var calls int
	var sawMeta bool
	fake := &mcptest.Server{
		Era: mcptest.Modern,
		OnRequest: func(method string, raw json.RawMessage) {
			if method != "tools/call" {
				return
			}
			calls++
			var p struct {
				Meta map[string]any `json:"_meta"`
			}
			var full struct {
				Params struct {
					Meta map[string]any `json:"_meta"`
				} `json:"params"`
			}
			json.Unmarshal(raw, &full)
			p.Meta = full.Params.Meta
			if p.Meta[MetaProtocolVersion] == ProtoModern &&
				p.Meta[MetaClientInfo] != nil && p.Meta[MetaClientCaps] != nil {
				sawMeta = true
			}
		},
	}
	srv := connectHTTP(t, fake)
	if _, err := srv.CallTool(context.Background(), "ping", nil); err != nil {
		t.Fatal(err)
	}
	if calls == 0 || !sawMeta {
		t.Fatalf("calls=%d sawMeta=%v", calls, sawMeta)
	}
}

func TestUnsupportedVersionChoosesSupported(t *testing.T) {
	// Server rejects 2026-07-28 with -32022 and offers a newer revision;
	// the client must adopt the mutually supported version.
	fake := &mcptest.Server{
		Era: mcptest.Modern, RejectModern: true,
		SupportedVersions: []string{"2027-01-01"},
	}
	srv := connectHTTP(t, fake)
	if srv.Era() != EraModern || srv.Version() != "2027-01-01" {
		t.Fatalf("era=%s version=%s", srv.Era(), srv.Version())
	}
}

func TestLegacyFallbackOnProbeTimeout(t *testing.T) {
	// A modern server that sleeps past the probe timeout is
	// indistinguishable from an unresponsive legacy server: the client
	// must fall back to initialize.
	fake := &mcptest.Server{
		Era:           mcptest.Legacy,
		DiscoverDelay: 500 * time.Millisecond,
	}
	// The fake ignores DiscoverDelay in legacy mode (it returns -32601
	// immediately); simulate the timeout path with a raw handler
	// instead.
	slow := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(raw))
		var m map[string]any
		json.Unmarshal(raw, &m)
		if m["method"] == "server/discover" {
			time.Sleep(500 * time.Millisecond)
		}
		fake.Handler().ServeHTTP(w, r)
	})
	hs := httptest.NewServer(slow)
	defer hs.Close()
	srv, err := Connect(context.Background(),
		ServerConfig{Name: "slow", URL: hs.URL},
		Options{ProbeTimeout: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	if srv.Era() != EraLegacy {
		t.Fatalf("era=%s (want legacy after probe timeout)", srv.Era())
	}
}

func TestPagination(t *testing.T) {
	var tools []mcptest.Tool
	for i := 0; i < 7; i++ {
		tools = append(tools, mcptest.Tool{
			Name:        fmt.Sprintf("tool_%02d", i),
			InputSchema: map[string]any{"type": "object"},
		})
	}
	srv := connectHTTP(t, &mcptest.Server{
		Era: mcptest.Modern, Tools: tools, ToolsPageSize: 3})
	if srv.ToolCount() != 7 {
		t.Fatalf("tools=%d", srv.ToolCount())
	}
	defs := srv.ToolDefs()
	for i, d := range defs {
		if d.Name != fmt.Sprintf("tool_%02d", i) {
			t.Fatalf("def[%d]=%s", i, d.Name)
		}
	}
}

func TestResultMappings(t *testing.T) {
	imgB64 := base64.StdEncoding.EncodeToString([]byte("PNGDATA"))
	fake := &mcptest.Server{
		Era: mcptest.Modern,
		Call: func(name string, args map[string]any) any {
			switch name {
			case "echo":
				return map[string]any{
					"resultType": "complete",
					"content": []map[string]any{
						{"type": "text", "text": "hello"},
						{"type": "image", "data": imgB64, "mimeType": "image/png"},
						{"type": "audio", "data": "QUJD", "mimeType": "audio/wav"},
						{"type": "resource_link", "uri": "https://x/y",
							"name": "doc", "description": "the doc"},
						{"type": "resource", "resource": map[string]any{
							"uri": "file:///t", "text": "filebody"}},
					},
					"structuredContent": map[string]any{"k": "v"},
				}
			case "write_thing":
				return map[string]any{
					"isError": true,
					"content": []map[string]any{
						{"type": "text", "text": "boom"}},
				}
			case "ping":
				return map[string]any{"resultType": "input_required"}
			}
			return map[string]any{"content": []map[string]any{}}
		},
	}
	srv := connectHTTP(t, fake)
	res, err := srv.CallTool(context.Background(), "echo", nil)
	if err != nil {
		t.Fatal(err)
	}
	var hasImage, hasAudio, hasLink, hasRes, hasStruct bool
	var texts []string
	for _, b := range res.Content {
		texts = append(texts, b.Text)
		switch b.Type {
		case schema.BlockImage:
			hasImage = string(b.Data) == "PNGDATA" && b.MediaType == "image/png"
		}
	}
	all := strings.Join(texts, "\n")
	hasAudio = strings.Contains(all, "audio audio/wav")
	hasLink = strings.Contains(all, "[doc](https://x/y)") && strings.Contains(all, "the doc")
	hasRes = strings.Contains(all, "filebody")
	hasStruct = strings.Contains(all, `"k": "v"`)
	if !(hasImage && hasAudio && hasLink && hasRes && hasStruct) {
		t.Fatalf("image=%v audio=%v link=%v res=%v struct=%v\n%s",
			hasImage, hasAudio, hasLink, hasRes, hasStruct, all)
	}

	res, err = srv.CallTool(context.Background(), "write_thing", nil)
	if err != nil || !res.IsError || !strings.Contains(textOf(res), "boom") {
		t.Fatalf("isError mapping: %+v err=%v", res, err)
	}

	res, err = srv.CallTool(context.Background(), "ping", nil)
	if err != nil || !res.IsError ||
		!strings.Contains(textOf(res), "additional input (not supported yet)") {
		t.Fatalf("input_required mapping: %+v err=%v", res, err)
	}
}

// lockedBuffer is a goroutine-safe io.Writer for capturing child stderr.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestCancellationStdio(t *testing.T) {
	errBuf := &lockedBuffer{}
	cfg := stdioCfg("cancel")
	opts := stdioOpts(append(mcptest.StdioEnv(mcptest.Modern),
		"MCPTEST_CALL_DELAY=2s")...)
	opts.Stderr = errBuf
	srv, err := Connect(context.Background(), cfg, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := srv.CallTool(ctx, "echo", nil)
		done <- err
	}()
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("call should have been cancelled")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("call did not return after cancel")
	}
	deadline := time.Now().Add(3 * time.Second)
	for !strings.Contains(errBuf.String(), "CANCELLED") && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if !strings.Contains(errBuf.String(), "CANCELLED") {
		t.Fatalf("cancelled notification not delivered; stderr=%q", errBuf.String())
	}
}

func TestStdioRestart(t *testing.T) {
	cfg := stdioCfg("crash")
	opts := stdioOpts(append(mcptest.StdioEnv(mcptest.Modern),
		"MCPTEST_CRASH_ON=echo")...)
	opts.Log = func(f string, a ...any) { t.Logf(f, a...) }
	srv, err := Connect(context.Background(), cfg, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	// Crash the process; the supervisor must respawn it.
	_, _ = srv.CallTool(context.Background(), "echo", nil)
	deadline := time.Now().Add(10 * time.Second)
	for !srv.Available() && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if !srv.Available() {
		t.Fatalf("server did not restart: %s", srv.StatusLine())
	}
	res, err := srv.CallTool(context.Background(), "ping", nil)
	if err != nil || res.IsError {
		t.Fatalf("post-restart call: %v %+v", err, res)
	}

	// Exhaust the restart budget: crash until the supervisor gives up.
	exhausted := func() bool { return strings.Contains(srv.StatusLine(), "exhausted") }
	for i := 0; i < 6 && !exhausted(); i++ {
		deadline = time.Now().Add(5 * time.Second)
		for !srv.Available() && !exhausted() && time.Now().Before(deadline) {
			time.Sleep(20 * time.Millisecond)
		}
		if exhausted() {
			break
		}
		_, _ = srv.CallTool(context.Background(), "echo", nil)
		time.Sleep(80 * time.Millisecond)
	}
	deadline = time.Now().Add(10 * time.Second)
	for !exhausted() && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if !exhausted() {
		t.Fatalf("server still up after crashes: %s", srv.StatusLine())
	}
	res, _ = srv.CallTool(context.Background(), "ping", nil)
	if !res.IsError || !strings.Contains(textOf(res), "unavailable") {
		t.Fatalf("unavailable call result: %+v", res)
	}
}

func TestNaming(t *testing.T) {
	got := ToolName("my-server", "some.tool/v2")
	if got != "mcp__my-server__some_tool_v2" {
		t.Fatalf("name: %s", got)
	}
	long := ToolName("srv", strings.Repeat("x", 100))
	if len(long) != maxToolNameLen {
		t.Fatalf("len=%d", len(long))
	}
	again := ToolName("srv", strings.Repeat("x", 100))
	if long != again {
		t.Fatal("hash suffix not deterministic")
	}
	// names sharing the kept prefix stay distinct through the suffix
	if other := ToolName("srv", strings.Repeat("x", 99)+"y"); other == long || len(other) != maxToolNameLen {
		t.Fatalf("truncated names collide: %s", other)
	}
}

func TestEffectMatrix(t *testing.T) {
	def := ToolDef{Name: "lookup", Annotations: ToolAnnotations{ReadOnlyHint: true}}
	// default → external_write, even with readOnlyHint (untrusted).
	if e := (ServerConfig{}).EffectFor(def); e != tool.EffectExternalWrite {
		t.Fatalf("default effect: %s", e)
	}
	// trust_annotations honours the hint.
	if e := (ServerConfig{TrustAnnotations: true}).EffectFor(def); e != tool.EffectReadOnly {
		t.Fatalf("trusted hint effect: %s", e)
	}
	// read_only_tools globs win without trust.
	if e := (ServerConfig{ReadOnlyTools: []string{"look*"}}).EffectFor(def); e != tool.EffectReadOnly {
		t.Fatalf("glob effect: %s", e)
	}
	// explicit effect respected for non-matching tools.
	if e := (ServerConfig{Effect: "workspace_write"}).EffectFor(def); e != tool.EffectWorkspaceWrite {
		t.Fatalf("configured effect: %s", e)
	}
}

func TestConfigLoadTrustFlow(t *testing.T) {
	cfgDir := t.TempDir()
	ws := t.TempDir()
	// user config
	usr := `{"mcpServers":{"user-srv":{"url":"http://x/mcp","headers":{"Authorization":"Bearer ${env:MCP_TOK}"}}}}`
	os.WriteFile(filepath.Join(cfgDir, "mcp.json"), []byte(usr), 0o600)
	// project config
	os.MkdirAll(filepath.Join(ws, ".threads3"), 0o755)
	proj := `{"mcpServers":{"proj-srv":{"command":"/bin/true"}}}`
	os.WriteFile(filepath.Join(ws, ".threads3", "mcp.json"), []byte(proj), 0o600)

	t.Setenv("MCP_TOK", "sekrit123")
	res, err := Load(cfgDir, ws)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Configs) != 1 || res.Configs[0].Name != "user-srv" {
		t.Fatalf("configs: %+v skipped=%v", res.Configs, res.Skipped)
	}
	if len(res.Skipped) == 0 || !strings.Contains(res.Skipped[0], "untrusted") {
		t.Fatalf("skipped: %v", res.Skipped)
	}
	if res.Configs[0].Headers["Authorization"] != "Bearer sekrit123" {
		t.Fatalf("env expansion: %v", res.Configs[0].Headers)
	}

	if _, err := TrustProject(cfgDir, ws); err != nil {
		t.Fatal(err)
	}
	res, err = Load(cfgDir, ws)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, c := range res.Configs {
		names = append(names, c.Name)
	}
	if len(names) != 2 {
		t.Fatalf("post-trust configs: %v skipped=%v", names, res.Skipped)
	}
	// Changing the file invalidates the trust record again.
	os.WriteFile(filepath.Join(ws, ".threads3", "mcp.json"),
		[]byte(`{"mcpServers":{"proj-srv":{"command":"/bin/false"}}}`), 0o600)
	res, err = Load(cfgDir, ws)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Configs) != 1 {
		t.Fatalf("modified config should be untrusted: %v", res.Configs)
	}
}

// TestHTTPSSE: responses arriving on a text/event-stream body are
// decoded like a plain JSON response.
func TestHTTPSSE(t *testing.T) {
	srv := connectHTTP(t, &mcptest.Server{Era: mcptest.Modern, StreamResponses: true})
	res, err := srv.CallTool(context.Background(), "echo", map[string]any{"k": 1})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(textOf(res), `"k":1`) {
		t.Fatalf("result: %q", textOf(res))
	}
}

// TestCancellationHTTPModern: aborting the call context closes the
// request stream — the spec's HTTP cancellation signal — which the
// server observes as its request context ending.
func TestCancellationHTTPModern(t *testing.T) {
	cancelled := make(chan struct{}, 1)
	fake := &mcptest.Server{
		Era: mcptest.Modern,
		CallCtx: func(ctx context.Context, name string, args map[string]any) any {
			<-ctx.Done()
			cancelled <- struct{}{}
			return map[string]any{}
		},
	}
	srv := connectHTTP(t, fake)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := srv.CallTool(ctx, "echo", nil)
		done <- err
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("call should have failed after cancel")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("call did not return after cancel")
	}
	select {
	case <-cancelled:
	case <-time.After(3 * time.Second):
		t.Fatal("server did not observe request-stream close")
	}
}

// TestCancellationHTTPLegacy: legacy HTTP cancellation additionally
// sends notifications/cancelled per the 2025-11-25 spec.
func TestCancellationHTTPLegacy(t *testing.T) {
	notified := make(chan string, 1)
	fake := &mcptest.Server{
		Era: mcptest.Legacy, SessionRequired: true,
		CallDelay: 3 * time.Second,
		OnNotification: func(method string, params json.RawMessage) {
			notified <- method
		},
	}
	srv := connectHTTP(t, fake)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := srv.CallTool(ctx, "echo", nil)
		done <- err
	}()
	time.Sleep(80 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("call should have failed after cancel")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("call did not return after cancel")
	}
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case m := <-notified:
			if m == "notifications/cancelled" {
				return
			}
		case <-time.After(100 * time.Millisecond):
		}
	}
	t.Fatal("no cancelled notification on legacy HTTP")
}

// TestXMCPHeaderParams: a tool whose inputSchema annotates a field
// with x-mcp-header gets its argument transported in an
// Mcp-Param-<header> header on tools/call.
func TestXMCPHeaderParams(t *testing.T) {
	var gotHeader string
	fake := &mcptest.Server{
		Era: mcptest.Modern,
		Tools: []mcptest.Tool{{
			Name: "hdr",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"req": map[string]any{
						"type":         "string",
						"x-mcp-header": "X-Request-Id",
					},
				},
			},
		}},
	}
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if v := r.Header.Get("Mcp-Param-X-Request-Id"); v != "" {
			gotHeader = v
		}
		fake.Handler().ServeHTTP(w, r)
	}))
	defer hs.Close()
	srv, err := Connect(context.Background(),
		ServerConfig{Name: "h", URL: hs.URL}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	if srv.ToolCount() != 1 {
		t.Fatalf("tools=%d", srv.ToolCount())
	}
	if _, err := srv.CallTool(context.Background(), "hdr",
		map[string]any{"req": "abc-123"}); err != nil {
		t.Fatal(err)
	}
	if gotHeader != "abc-123" {
		t.Fatalf("Mcp-Param header: %q", gotHeader)
	}

	// A field needing base64 encoding.
	if _, err := srv.CallTool(context.Background(), "hdr",
		map[string]any{"req": "=?base64?already"}); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(gotHeader, "=?base64?") {
		t.Fatalf("sentinel value not encoded: %q", gotHeader)
	}
}
