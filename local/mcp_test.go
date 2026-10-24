package local_test

// End-to-end MCP tests: a real stdio fake (re-exec'd test binary) wired
// through local.Open, the fake model and the runtime approval flow.

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/internal/mcptest"
	"github.com/threads3/framework/local"
	"github.com/threads3/framework/mcp"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

func TestMain(m *testing.M) {
	if mcptest.RunStdioIfRequested() {
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func mcpStdioConfig(t *testing.T, extra string) string {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("THREADS3_CONFIG_DIR", dir)
	cfg := `{"mcpServers":{"srv":{"command":` + mustJSON(os.Args[0]) + `,
		"args":["-test.run=TestMCPHelperProcess"],
		"env":{"MCPTEST_STDIO":"1","MCPTEST_ERA":"modern","TOKEN":"${env:MCP_TEST_SECRET}"}` + extra + `}}}`
	if err := os.WriteFile(filepath.Join(dir, "mcp.json"), []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func mustJSON(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

func toolMsgL(callID, name string, input string) *schema.Message {
	return &schema.Message{Role: "assistant", Content: []schema.Block{{
		Type: schema.BlockToolUse, ToolCallID: callID, ToolName: name,
		Input: json.RawMessage(input)}}}
}

func textMsgL(s string) *schema.Message {
	return &schema.Message{Role: "assistant",
		Content: []schema.Block{{Type: schema.BlockText, Text: s}}}
}

func waitTerminal(t *testing.T, e *runtime.Engine, runID string) store.RunRecord {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		v, err := e.Get(context.Background(), runID)
		if err == nil && (v.Record.Status == store.RunSucceeded ||
			v.Record.Status == store.RunFailed || v.Record.Status == store.RunCancelled) {
			return v.Record
		}
		time.Sleep(20 * time.Millisecond)
	}
	v, _ := e.Get(context.Background(), runID)
	t.Fatalf("run did not terminate; status=%v", v.Record.Status)
	return store.RunRecord{}
}

// TestMCPEndToEnd: local.Open connects a stdio MCP server, the model
// calls mcp__srv__echo (read-only via read_only_tools so auto-edit does
// not ask) and the result flows back to the model.
func TestMCPEndToEnd(t *testing.T) {
	t.Setenv("MCP_TEST_SECRET", "sekrit-777")
	mcpStdioConfig(t, `,"read_only_tools":["echo","ping"]`)

	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsgL("c1", "mcp__srv__echo", `{"x":1}`)},
		{Message: textMsgL("saw the echo")},
	}})
	cli, err := local.Open(context.Background(), local.Config{
		Workspace: t.TempDir(), Model: fm, Coding: false})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	var found bool
	for _, l := range cli.MCPLines() {
		if strings.Contains(l, "mcp: srv (modern, 3 tools)") {
			found = true
		}
		if strings.Contains(l, "sekrit-777") {
			t.Fatalf("secret leaked into startup line: %s", l)
		}
	}
	if !found {
		t.Fatalf("startup lines: %v", cli.MCPLines())
	}
	toolNames := cli.MCPToolNames()
	if len(toolNames) != 3 {
		t.Fatalf("mcp tools: %v", toolNames)
	}

	def := agent.Definition{
		Name: "t", Tools: toolNames,
		Policy: policy.Config{Mode: policy.Mode("auto-edit")},
	}
	ref, err := cli.Submit(context.Background(), runtime.SubmitRequest{
		RequestID: "r1", Definition: def, Input: runtime.TextInput("go"),
	})
	if err != nil {
		t.Fatal(err)
	}
	rec := waitTerminal(t, cli.Engine, ref.RunID)
	if rec.Status != store.RunSucceeded {
		t.Fatalf("status=%s", rec.Status)
	}
	v, err := cli.Get(context.Background(), ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	blob, _ := json.Marshal(v)
	if !strings.Contains(string(blob), `"x":1`) {
		t.Fatal("echo result not in run view")
	}
	if strings.Contains(string(blob), "sekrit-777") {
		t.Fatal("expanded secret leaked into run events/view")
	}
}

// TestMCPApprovalMatrix: an unconfigured MCP tool defaults to
// external_write and must be approved under auto-edit; with
// read_only_tools covering it the same call is silent.
func TestMCPApprovalMatrix(t *testing.T) {
	t.Setenv("MCP_TEST_SECRET", "sekrit-777")

	// external_write (no read_only_tools) → approval under auto-edit.
	mcpStdioConfig(t, ``)
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsgL("c1", "mcp__srv__echo", `{}`)},
		{Message: textMsgL("approved done")},
	}})
	cli, err := local.Open(context.Background(), local.Config{
		Workspace: t.TempDir(), Model: fm, Coding: false})
	if err != nil {
		t.Fatal(err)
	}
	def := agent.Definition{
		Name: "t", Tools: cli.MCPToolNames(),
		Policy: policy.Config{Mode: policy.Mode("auto-edit")},
	}
	ref, err := cli.Submit(context.Background(), runtime.SubmitRequest{
		RequestID: "r-approval", Definition: def, Input: runtime.TextInput("go"),
	})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(15 * time.Second)
	var callID string
	for time.Now().Before(deadline) && callID == "" {
		v, err := cli.Get(context.Background(), ref.RunID)
		if err == nil && len(v.Pending) == 1 {
			callID = v.Pending[0].CallID
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if callID == "" {
		cli.Close()
		t.Fatal("external_write MCP tool did not wait for approval under auto-edit")
	}
	if err := cli.Decide(context.Background(), runtime.Decision{
		CallID: callID, Approve: true, Actor: "test"}); err != nil {
		t.Fatal(err)
	}
	rec := waitTerminal(t, cli.Engine, ref.RunID)
	if rec.Status != store.RunSucceeded {
		t.Fatalf("status=%s", rec.Status)
	}
	cli.Close()

	// read_only_tools → silent allow.
	mcpStdioConfig(t, `,"read_only_tools":["echo","ping","write_thing"]`)
	fm2 := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsgL("c1", "mcp__srv__write_thing", `{}`)},
		{Message: textMsgL("done")},
	}})
	cli2, err := local.Open(context.Background(), local.Config{
		Workspace: t.TempDir(), Model: fm2, Coding: false})
	if err != nil {
		t.Fatal(err)
	}
	defer cli2.Close()
	def2 := agent.Definition{
		Name: "t", Tools: cli2.MCPToolNames(),
		Policy: policy.Config{Mode: policy.Mode("auto-edit")},
	}
	ref2, err := cli2.Submit(context.Background(), runtime.SubmitRequest{
		RequestID: "r-readonly", Definition: def2, Input: runtime.TextInput("go"),
	})
	if err != nil {
		t.Fatal(err)
	}
	rec = waitTerminal(t, cli2.Engine, ref2.RunID)
	if rec.Status != store.RunSucceeded {
		t.Fatalf("status=%s", rec.Status)
	}
	v, _ := cli2.Get(context.Background(), ref2.RunID)
	if len(v.Pending) != 0 {
		t.Fatal("read-only MCP tool should not have waited for approval")
	}
}

// TestMCPUntrustedProjectSkipped: a workspace mcp.json is skipped until
// `mcp trust` records its digest.
func TestMCPUntrustedProjectSkipped(t *testing.T) {
	t.Setenv("MCP_TEST_SECRET", "sekrit-777")
	cfgDir := t.TempDir()
	t.Setenv("THREADS3_CONFIG_DIR", cfgDir)
	ws := t.TempDir()
	if err := os.MkdirAll(filepath.Join(ws, ".threads3"), 0o755); err != nil {
		t.Fatal(err)
	}
	proj := `{"mcpServers":{"srv":{"command":` + mustJSON(os.Args[0]) + `,
		"env":{"MCPTEST_STDIO":"1","MCPTEST_ERA":"modern"}}}}`
	os.WriteFile(filepath.Join(ws, ".threads3", "mcp.json"), []byte(proj), 0o600)

	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: textMsgL("hi")}}})
	cli, err := local.Open(context.Background(), local.Config{
		Workspace: ws, Model: fm, Coding: false})
	if err != nil {
		t.Fatal(err)
	}
	var warned bool
	for _, l := range cli.MCPLines() {
		if strings.Contains(l, "untrusted") {
			warned = true
		}
	}
	if !warned || len(cli.MCPToolNames()) != 0 {
		cli.Close()
		t.Fatalf("untrusted project config was not skipped: %v", cli.MCPLines())
	}
	cli.Close()

	if _, err := mcp.TrustProject(cfgDir, ws); err != nil {
		t.Fatal(err)
	}
	cli2, err := local.Open(context.Background(), local.Config{
		Workspace: ws, Model: fm, Coding: false})
	if err != nil {
		t.Fatal(err)
	}
	defer cli2.Close()
	if len(cli2.MCPToolNames()) != len(mcptest.DefaultTools) {
		t.Fatalf("trusted project config did not load: %v lines=%v",
			cli2.MCPToolNames(), cli2.MCPLines())
	}
}
