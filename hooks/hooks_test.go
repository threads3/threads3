package hooks

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeCfg(t *testing.T, dir, body string) string {
	t.Helper()
	p := filepath.Join(dir, "hooks.json")
	os.MkdirAll(filepath.Dir(p), 0o700)
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoad(t *testing.T) {
	cfg := t.TempDir()
	writeCfg(t, cfg, `{"hooks":{"PreToolUse":[{"matcher":"bash","command":"x","timeout":3}]}}`)
	res, err := Load(cfg, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(res.ByEvent[EventPreToolUse]) != 1 || res.ByEvent[EventPreToolUse][0].Scope != "user" {
		t.Fatalf("byEvent: %+v", res.ByEvent)
	}
}

func TestLoadProjectUntrusted(t *testing.T) {
	cfg, ws := t.TempDir(), t.TempDir()
	os.MkdirAll(filepath.Join(ws, ".threads3"), 0o700)
	os.WriteFile(filepath.Join(ws, ".threads3", "hooks.json"),
		[]byte(`{"hooks":{"PreToolUse":[{"matcher":"*","command":"x"}]}}`), 0o600)
	res, _ := Load(cfg, ws)
	if len(res.ByEvent[EventPreToolUse]) != 0 || len(res.Skipped) == 0 || res.Trusted {
		t.Fatalf("untrusted project file should be skipped: %+v", res)
	}
	if res.Preview == "" {
		t.Fatal("preview missing")
	}
	if _, err := TrustProject(cfg, ws); err != nil {
		t.Fatal(err)
	}
	res, _ = Load(cfg, ws)
	if !res.Trusted || len(res.ByEvent[EventPreToolUse]) != 1 {
		t.Fatalf("trusted project not loaded: %+v", res.ByEvent)
	}
}

func TestRunSemantics(t *testing.T) {
	in := Input{Tool: "bash", Workdir: t.TempDir(), RunID: "r1", TaskID: "t1",
		Input: []byte(`{"command":"ls"}`)}

	// exit 0 → none
	o := Run(context.Background(), Hook{Matcher: "bash", Command: "exit 0"}, EventPreToolUse, in)
	if o.Decision != DecNone || o.Err != nil {
		t.Fatalf("exit0: %+v", o)
	}
	// exit 2 → deny w/ stderr reason
	o = Run(context.Background(), Hook{Matcher: "bash", Command: "echo nope >&2; exit 2"}, EventPreToolUse, in)
	if o.Decision != DecDeny || o.Reason != "nope" {
		t.Fatalf("exit2: %+v", o)
	}
	// exit 0 + JSON stdout → ask
	o = Run(context.Background(), Hook{Matcher: "bash", Command: `echo '{"decision":"ask","reason":"r"}'`}, EventPreToolUse, in)
	if o.Decision != DecAsk || o.Reason != "r" {
		t.Fatalf("json: %+v", o)
	}
	// env + stdin visible to the command
	o = Run(context.Background(), Hook{Matcher: "bash", Command: `test "$THREADS3_HOOK_EVENT" = "PreToolUse" && test "$THREADS3_TOOL_NAME" = "bash" && cat | grep -q '"tool":"bash"' && echo '{"decision":"ask","reason":"seen"}'`}, EventPreToolUse, in)
	if o.Decision != DecAsk {
		t.Fatalf("env/stdin: %+v", o)
	}
	// spawn failure → Err (fail-open)
	o = Run(context.Background(), Hook{Matcher: "bash", Command: "sleep 30", Timeout: 1}, EventPreToolUse, in)
	if o.Err == nil {
		t.Fatal("timeout should yield Err")
	}
	// matcher glob
	if !Match("edit_*", "edit_file") || Match("bash", "edit_file") || !Match("*", "anything") {
		t.Fatal("glob")
	}
}

func TestRunnerPreStrictest(t *testing.T) {
	cfg := t.TempDir()
	writeCfg(t, cfg, `{"hooks":{"PreToolUse":[
		{"matcher":"*","command":"echo '{\"decision\":\"ask\",\"reason\":\"a\"}'"},
		{"matcher":"*","command":"exit 2","timeout":5}]}}`)
	res, _ := Load(cfg, "")
	r := NewRunner(res)
	out := r.Pre(context.Background(), "bash", []byte(`{}`), "r", "t", t.TempDir())
	if out.Decision != DecDeny || len(out.Traces) != 2 {
		t.Fatalf("strictest: %+v", out)
	}
}

func TestRunnerPost(t *testing.T) {
	cfg := t.TempDir()
	writeCfg(t, cfg, `{"hooks":{"PostToolUse":[
		{"matcher":"bash","command":"echo hint"},
		{"matcher":"bash","command":"echo bad >&2; exit 2"}]}}`)
	res, _ := Load(cfg, "")
	out := NewRunner(res).Post(context.Background(), "bash", []byte(`{}`), "r", "t", t.TempDir(), "result", false)
	if !strings.Contains(out.Append, "[hook] hint") || !out.IsError {
		t.Fatalf("post: %+v", out)
	}
}
