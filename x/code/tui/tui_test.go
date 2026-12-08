package tui_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/model"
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

func TestActiveThreadChange(t *testing.T) {
	dir := t.TempDir()
	reply := fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn}}
	a, err := code.New(fake.New(fake.Config{Steps: []fake.Step{reply, reply}}), code.Config{Workdir: dir, ConfigDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	var changes []string
	model := tui.New(tui.Config{Agent: a, Workdir: dir, OnThreadChange: func(id string) {
		changes = append(changes, id)
	}})
	submit := func(text string) {
		t.Helper()
		for _, r := range text {
			model, _ = model.Update(key(r, string(r)))
		}
		var cmd tea.Cmd
		model, cmd = model.Update(key(tea.KeyEnter, ""))
		model = drain(t, model, cmd)
	}
	submit("/fork missing")
	if len(changes) != 0 {
		t.Fatalf("failed fork notified the host: %v", changes)
	}
	submit("first turn")
	if len(changes) != 1 || changes[0] == "" {
		t.Fatalf("generated thread not reported: %v", changes)
	}
	submit("/fork new-branch")
	if len(changes) != 2 || changes[1] != "new-branch" {
		t.Fatalf("fork thread not reported: %v", changes)
	}
	submit("same thread")
	if len(changes) != 2 {
		t.Fatalf("unchanged thread reported again: %v", changes)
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

func TestCancelledFirstTurnKeepsActiveThread(t *testing.T) {
	dir := t.TempDir()
	started := make(chan struct{})
	m := model.FromFunc(model.Info{Provider: "fake", Model: "blocking"}, model.Capabilities{}, func(ctx context.Context, _ *model.Request) (*schema.Message, error) {
		select {
		case <-started:
			return &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn}, nil
		default:
			close(started)
			<-ctx.Done()
			return nil, ctx.Err()
		}
	})
	a, err := code.New(m, code.Config{Workdir: dir, ConfigDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	var changes []string
	ui := tui.New(tui.Config{Agent: a, Workdir: dir, OnThreadChange: func(id string) {
		changes = append(changes, id)
	}})
	submit := func(text string) tea.Cmd {
		ui, _ = ui.Update(key(0, text))
		var cmd tea.Cmd
		ui, cmd = ui.Update(key(tea.KeyEnter, ""))
		return cmd
	}
	cmd := submit("first prompt")
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("first model request did not start")
	}
	if len(changes) != 0 {
		t.Fatalf("hook fired before the first turn settled: %v", changes)
	}
	ui, _ = ui.Update(key(tea.KeyEscape, ""))
	ui = drain(t, ui, cmd)

	sessions, err := a.Env.Sessions(t.Context())
	if err != nil || len(sessions) != 1 {
		t.Fatalf("after cancellation: sessions=%v, err=%v", sessions, err)
	}
	id := sessions[0].Header.ID
	view, err := a.View(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	var saved bool
	for _, msg := range view.Messages {
		for _, block := range msg.Content {
			if msg.Role == schema.RoleUser && block.Text == "first prompt" {
				saved = true
			}
		}
	}
	if !saved {
		t.Fatal("cancelled prompt was not committed")
	}
	notified := len(changes) == 1 && changes[0] == id
	cmd = submit("next prompt")
	ui = drain(t, ui, cmd)
	sessions, err = a.Env.Sessions(t.Context())
	if err != nil || len(sessions) != 1 || !notified || len(changes) != 1 {
		t.Fatalf("after next prompt: sessions=%d, err=%v; hook notified of original thread=%t, changes=%v", len(sessions), err, notified, changes)
	}
	view, err = a.View(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	for _, msg := range view.Messages {
		for _, block := range msg.Content {
			if msg.Role == schema.RoleUser && block.Text == "next prompt" {
				return
			}
		}
	}
	t.Fatalf("next prompt was not committed: %s", ui.View().Content)
}

func TestRunningFirstTurnSteeringDoesNotBlockAndRuns(t *testing.T) {
	dir := t.TempDir()
	calls := make(chan struct{}, 4)
	release := make(chan struct{})
	m := model.FromFunc(model.Info{Provider: "fake", Model: "blocking"}, model.Capabilities{}, func(ctx context.Context, _ *model.Request) (*schema.Message, error) {
		calls <- struct{}{}
		select {
		case <-release:
			return &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	a, err := code.New(m, code.Config{Workdir: dir, ConfigDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	ui := tui.New(tui.Config{Agent: a, Workdir: dir})
	submit := func(text string) tea.Cmd {
		ui, _ = ui.Update(key(0, text))
		var cmd tea.Cmd
		ui, cmd = ui.Update(key(tea.KeyEnter, ""))
		return cmd
	}
	cmd := submit("first prompt")
	select {
	case <-calls:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("first model request did not start")
	}
	steered := make(chan tea.Cmd, 1)
	go func() { steered <- submit("!guidance") }()
	select {
	case steerCmd := <-steered:
		close(release)
		if steerCmd != nil {
			ui, _ = ui.Update(steerCmd())
		}
	case <-time.After(250 * time.Millisecond):
		close(release)
		<-steered
		t.Error("steering blocked the UI while the model request was active")
	}
	ui = drain(t, ui, cmd)
	ui = drain(t, ui, submit("next prompt"))
	sessions, err := a.Env.Sessions(t.Context())
	if err != nil || len(sessions) != 1 {
		t.Fatalf("sessions=%v, err=%v", sessions, err)
	}
	view, err := a.View(t.Context(), sessions[0].Header.ID)
	if err != nil {
		t.Fatal(err)
	}
	var prompts []string
	for _, msg := range view.Messages {
		if msg.Role == schema.RoleUser {
			for _, block := range msg.Content {
				prompts = append(prompts, block.Text)
			}
		}
	}
	if strings.Join(prompts, ", ") != "first prompt, guidance, next prompt" {
		t.Fatalf("prompts=%v, view=%s", prompts, ui.View().Content)
	}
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
	model, cmd = model.Update(key('y', "y"))
	model = drain(t, model, cmd)
	if b, err := os.ReadFile(filepath.Join(dir, "a.txt")); err != nil || string(b) != "alpha" {
		t.Fatalf("file %q %v; view %q", b, err, model.View().Content)
	}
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
