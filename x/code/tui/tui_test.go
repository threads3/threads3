package tui_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
	code "github.com/threads3/threads3/x/code"
	"github.com/threads3/threads3/x/code/tui"
)

func key(codepoint rune, text string) tea.KeyPressMsg {
	return tea.KeyPressMsg{Code: codepoint, Text: text}
}

func TestSlashCommandView(t *testing.T) {
	dir := t.TempDir()
	conf := t.TempDir()
	m := fake.New(fake.Config{Steps: []fake.Step{{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn}}}})
	a, err := code.New(m, code.Config{Workdir: dir, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	model := tui.New(tui.Config{Agent: a, Workdir: dir})
	for _, r := range "/cost" {
		model, _ = model.Update(key(r, string(r)))
	}
	model, _ = model.Update(key(tea.KeyEnter, ""))
	view := model.View().Content
	if !strings.Contains(view, "usage:") || !strings.Contains(view, "> ") {
		t.Fatalf("view %q", view)
	}
}

func drain(t *testing.T, model tea.Model, cmd tea.Cmd) tea.Model {
	t.Helper()
	for i := 0; cmd != nil && i < 100; i++ {
		msg := cmd()
		model, cmd = model.Update(msg)
	}
	return model
}

func TestPromptStreamsAndRunsTool(t *testing.T) {
	dir := t.TempDir()
	conf := t.TempDir()
	m := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "w", ToolName: "write_file", Input: json.RawMessage(`{"path":"a.txt","content":"alpha"}`)}}}},
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}},
	}})
	a, err := code.New(m, code.Config{Workdir: dir, ConfigDir: conf, ApprovalMode: code.ModeAuto})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	model := tui.New(tui.Config{Agent: a, Workdir: dir})
	for _, r := range "write" {
		model, _ = model.Update(key(r, string(r)))
	}
	var cmd tea.Cmd
	model, cmd = model.Update(key(tea.KeyEnter, ""))
	model = drain(t, model, cmd)
	view := model.View().Content
	if !strings.Contains(view, "write_file") || !strings.Contains(view, "done") || !strings.Contains(view, "ready") {
		t.Fatalf("view %q", view)
	}
	if b, err := os.ReadFile(filepath.Join(dir, "a.txt")); err != nil || string(b) != "alpha" {
		t.Fatalf("file %q %v", b, err)
	}
}

func TestApprovalAnswerResumes(t *testing.T) {
	dir := t.TempDir()
	conf := t.TempDir()
	m := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "w", ToolName: "write_file", Input: json.RawMessage(`{"path":"a.txt","content":"alpha"}`)}}}},
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}},
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "follow-up"}}}},
	}})
	a, err := code.New(m, code.Config{Workdir: dir, ConfigDir: conf, ApprovalMode: code.ModeAsk})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	model := tui.New(tui.Config{Agent: a, Workdir: dir})
	for _, r := range "write" {
		model, _ = model.Update(key(r, string(r)))
	}
	var cmd tea.Cmd
	model, cmd = model.Update(key(tea.KeyEnter, ""))
	model = drain(t, model, cmd)
	if !strings.Contains(model.View().Content, "approval required") {
		t.Fatalf("no approval in %q", model.View().Content)
	}
	assertRows := func(wantResults int) {
		t.Helper()
		view := model.View().Content
		if strings.Count(view, "→ write_file") != 1 || strings.Count(view, "✓ write_file") != wantResults {
			t.Fatalf("unexpected tool rows: %q", view)
		}
	}
	assertRows(0)
	model, cmd = model.Update(key('y', "y"))
	model = drain(t, model, cmd)
	if b, err := os.ReadFile(filepath.Join(dir, "a.txt")); err != nil || string(b) != "alpha" {
		t.Fatalf("file %q %v; view %q", b, err, model.View().Content)
	}
	assertRows(1)
	model, _ = model.Update(key('h', "h"))
	model, cmd = model.Update(key(tea.KeyEnter, ""))
	model = drain(t, model, cmd)
	assertRows(1)
}

func TestEachApprovalNeedsDecision(t *testing.T) {
	dir := t.TempDir()
	conf := t.TempDir()
	call := func(id, path string) schema.Block {
		return schema.Block{Type: schema.BlockToolUse, ToolCallID: id, ToolName: "write_file", Input: json.RawMessage(`{"path":"` + path + `","content":"x"}`)}
	}
	m := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{call("a", "a.txt"), call("b", "b.txt")}}},
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}},
	}})
	a, err := code.New(m, code.Config{Workdir: dir, ConfigDir: conf, ApprovalMode: code.ModeAsk})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	model := tui.New(tui.Config{Agent: a, Workdir: dir})
	for _, r := range "write" {
		model, _ = model.Update(key(r, string(r)))
	}
	var cmd tea.Cmd
	model, cmd = model.Update(key(tea.KeyEnter, ""))
	model = drain(t, model, cmd)
	model, cmd = model.Update(key('y', "y"))
	if cmd != nil {
		t.Fatal("first approval resumed before the second decision")
	}
	if strings.Count(model.View().Content, "approval required") < 2 {
		t.Fatalf("second approval not shown: %q", model.View().Content)
	}
	model, cmd = model.Update(key('y', "y"))
	_ = drain(t, model, cmd)
	for _, name := range []string{"a.txt", "b.txt"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

func TestApprovalModeChangeRejectsLegacySession(t *testing.T) {
	dir, conf := t.TempDir(), t.TempDir()
	a, err := code.New(fake.New(fake.Config{}), code.Config{Workdir: dir, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	ctx := context.Background()
	h, err := a.Env.Store.Create(ctx, log.Header{ID: "legacy"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.Append(ctx, log.Step.MustNew(log.StepData{Key: "input#1", Result: json.RawMessage(`1`)}))
	closeErr := h.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("write legacy fixture: %v, %v", err, closeErr)
	}
	model := tui.New(tui.Config{Agent: a, Workdir: dir, Thread: "legacy", SetApprovalMode: func(code.ApprovalMode) (*code.Agent, error) {
		t.Fatal("setter called for a legacy session")
		return nil, nil
	}})
	for _, r := range "/approve-mode auto" {
		model, _ = model.Update(key(r, string(r)))
	}
	model, _ = model.Update(key(tea.KeyEnter, ""))
	if view := model.View().Content; !strings.Contains(view, "approval mode cannot be changed") {
		t.Fatalf("legacy mode switch not refused: %q", view)
	}
}
