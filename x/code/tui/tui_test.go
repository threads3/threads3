package tui_test

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	code "github.com/threads3/threads3/x/code"
	"github.com/threads3/threads3/x/code/tui"
)

func key(codepoint rune, text string) tea.KeyPressMsg {
	return tea.KeyPressMsg{Code: codepoint, Text: text}
}

func TestHostCommandOverridesBuiltinHelp(t *testing.T) {
	model := tui.New(tui.Config{Commands: map[string]func(string) string{
		"help": func(args string) string {
			if args != "" {
				return "unexpected help args"
			}
			return "product-specific help"
		},
	}})
	for _, r := range "/help" {
		model, _ = model.Update(key(r, string(r)))
	}
	model, _ = model.Update(key(tea.KeyEnter, ""))
	view := model.View().Content
	if !strings.Contains(view, "product-specific help") {
		t.Fatalf("host help override did not render: %q", view)
	}
	if strings.Contains(view, "editing: arrows/ctrl+a/e/u/k/w") {
		t.Fatalf("built-in help rendered despite host override: %q", view)
	}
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
	if view := ui.View().Content; !strings.Contains(view, "\x1b[7m cancelled \x1b[m") {
		t.Fatalf("cancelling turn did not render a cancelled status: %q", view)
	}
	ui = drain(t, ui, cmd)
	if view := ui.View().Content; !strings.Contains(view, "\x1b[7m ready \x1b[m") {
		t.Fatalf("drained cancellation did not return to ready status: %q", view)
	}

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

func TestRecoveryPrecedesFollowUpSnapshot(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	git := exec.Command("git", "init", dir)
	if out, err := git.CombinedOutput(); err != nil {
		t.Fatalf("git init: %s: %v", out, err)
	}
	path := filepath.Join(dir, "state.txt")
	if err := os.WriteFile(path, []byte("before-recovery"), 0o600); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	var calls atomic.Int32
	m := model.FromFunc(model.Info{Provider: "fake", Model: "recovery"}, model.Capabilities{}, func(ctx context.Context, _ *model.Request) (*schema.Message, error) {
		call := calls.Add(1)
		switch call {
		case 1:
			close(started)
			<-ctx.Done()
			return nil, ctx.Err()
		case 2, 4:
			id, body := "recover", "after-recovery"
			if call == 4 {
				id, body = "followup", "after-followup"
			}
			args, _ := json.Marshal(map[string]string{"path": "state.txt", "content": body})
			return &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{
				{Type: schema.BlockToolUse, ToolCallID: id, ToolName: "write_file", Input: args},
			}}, nil
		default:
			return &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn}, nil
		}
	})
	a, err := code.New(m, code.Config{Workdir: dir, ConfigDir: t.TempDir(), ApprovalMode: code.ModeAuto})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	var thread string
	ui := tui.New(tui.Config{Agent: a, Workdir: dir, OnThreadChange: func(id string) { thread = id }})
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
	ui, _ = ui.Update(key(tea.KeyEscape, ""))
	ui = drain(t, ui, cmd)
	ui = drain(t, ui, submit("follow-up @state.txt"))
	if data, err := os.ReadFile(path); err != nil || string(data) != "after-followup" {
		t.Fatalf("follow-up did not edit the file: %q, %v; %s", data, err, ui.View().Content)
	}
	t.Run("attachment", func(t *testing.T) {
		view, err := a.View(t.Context(), thread)
		if err != nil {
			t.Fatal(err)
		}
		for _, msg := range view.Messages {
			for _, block := range msg.Content {
				if msg.Role == schema.RoleUser && strings.Contains(block.Text, "follow-up @state.txt") &&
					strings.Contains(block.Text, "after-recovery") && !strings.Contains(block.Text, "before-recovery") {
					return
				}
			}
		}
		t.Errorf("follow-up did not include the recovered file contents: %v", view.Messages)
	})
	t.Run("undo", func(t *testing.T) {
		submit("/undo")
		if data, err := os.ReadFile(path); err != nil || string(data) != "after-recovery" {
			t.Errorf("undo did not preserve the recovered edit: %q, %v; %s", data, err, ui.View().Content)
		}
	})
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

func TestMultilinePromptPreservesWhitespaceInDurableInput(t *testing.T) {
	dir := t.TempDir()
	m := fake.New(fake.Config{Steps: []fake.Step{{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn}}}})
	a, err := code.New(m, code.Config{Workdir: dir, ConfigDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	ui := tui.New(tui.Config{Agent: a, Workdir: dir})
	typeText := func(text string) {
		t.Helper()
		for _, r := range text {
			ui, _ = ui.Update(key(r, string(r)))
		}
	}
	typeText("alpha")
	ui, _ = ui.Update(tea.KeyPressMsg{Code: tea.KeyEnter, Mod: tea.ModShift})
	typeText("  beta")
	var cmd tea.Cmd
	ui, cmd = ui.Update(key(tea.KeyEnter, ""))
	ui = drain(t, ui, cmd)

	sessions, err := a.Env.Sessions(t.Context())
	if err != nil || len(sessions) != 1 {
		t.Fatalf("sessions=%v, err=%v", sessions, err)
	}
	view, err := a.View(t.Context(), sessions[0].Header.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, msg := range view.Messages {
		if msg.Role != schema.RoleUser {
			continue
		}
		for _, block := range msg.Content {
			if block.Text == "alpha\n  beta" {
				return
			}
		}
	}
	t.Fatalf("multiline prompt whitespace was not preserved in durable input: %s", ui.View().Content)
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
	if view := model.View().Content; !strings.Contains(view, "approval required") || !strings.Contains(view, "a.txt") {
		t.Fatalf("approval does not show the write target in %q", view)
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

func TestApprovalRespondReturnsOperatorResultWithoutRunningTool(t *testing.T) {
	dir := t.TempDir()
	conf := t.TempDir()
	m := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "w", ToolName: "write_file", Input: json.RawMessage(`{"path":"manual.txt","content":"must not be written"}`)}}}},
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
	if view := model.View().Content; !strings.Contains(view, "approval required") || !strings.Contains(view, "ctrl+r respond") {
		t.Fatalf("approval does not offer respond in %q", view)
	}
	model, cmd = model.Update(tea.KeyPressMsg{Code: 'r', Mod: tea.ModCtrl})
	if cmd != nil {
		t.Fatal("entering respond mode resumed the approval before operator text")
	}
	model, cmd = model.Update(key(tea.KeyEnter, ""))
	if cmd != nil || !strings.Contains(model.View().Content, "respond requires a non-empty result") {
		t.Fatalf("empty respond was accepted or did not explain the requirement: %q", model.View().Content)
	}
	for _, r := range "operator finished it manually" {
		model, _ = model.Update(key(r, string(r)))
	}
	model, cmd = model.Update(key(tea.KeyEnter, ""))
	model = drain(t, model, cmd)
	if _, err := os.Stat(filepath.Join(dir, "manual.txt")); !os.IsNotExist(err) {
		t.Fatalf("respond unexpectedly executed write_file: %v", err)
	}
	if view := model.View().Content; !strings.Contains(view, "done") {
		t.Fatalf("respond did not resume the turn: %q", view)
	}
}

func TestApprovalPrintableRStartsOrdinaryDraft(t *testing.T) {
	dir := t.TempDir()
	m := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "w", ToolName: "write_file", Input: json.RawMessage(`{"path":"a.txt","content":"alpha"}`)}}}},
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}},
	}})
	a, err := code.New(m, code.Config{Workdir: dir, ConfigDir: t.TempDir(), ApprovalMode: code.ModeAsk})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	model := tui.New(tui.Config{Agent: a, Workdir: dir})
	model, _ = model.Update(key('w', "w"))
	model, cmd := model.Update(key(tea.KeyEnter, ""))
	model = drain(t, model, cmd)
	if !strings.Contains(model.View().Content, "ctrl+r respond") {
		t.Fatalf("test approval does not offer respond: %q", model.View().Content)
	}
	for _, r := range "run tests" {
		model, cmd = model.Update(key(r, string(r)))
		if cmd != nil {
			t.Fatalf("typing follow-up %q answered the approval early", "run tests")
		}
	}
	view := model.View().Content
	if !strings.Contains(view, "> run tests") {
		t.Fatalf("printable r did not remain ordinary follow-up text: %q", view)
	}
	if _, err := os.Stat(filepath.Join(dir, "a.txt")); !os.IsNotExist(err) {
		t.Fatalf("typing follow-up unexpectedly resolved the tool: %v", err)
	}
}

func TestApprovalShortcutsOnlyOnEmptyDraft(t *testing.T) {
	for _, tc := range []struct {
		mode   code.ApprovalMode
		answer rune
	}{
		{code.ModeYolo, 'y'},
		{code.ModePlan, 'n'},
	} {
		t.Run(string(tc.mode), func(t *testing.T) {
			dir := t.TempDir()
			m := fake.New(fake.Config{Steps: []fake.Step{
				{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "w", ToolName: "write_file", Input: json.RawMessage(`{"path":"a.txt","content":"alpha"}`)}}}},
				{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}},
			}})
			a, err := code.New(m, code.Config{Workdir: dir, ConfigDir: t.TempDir(), ApprovalMode: code.ModeAsk})
			if err != nil {
				t.Fatal(err)
			}
			defer a.Close()
			var mode code.ApprovalMode
			model := tui.New(tui.Config{Agent: a, Workdir: dir, ApprovalMode: code.ModeAsk, SetApprovalMode: func(next code.ApprovalMode) (*code.Agent, error) {
				mode = next
				return a, nil
			}})
			model, _ = model.Update(key('w', "write"))
			model, cmd := model.Update(key(tea.KeyEnter, ""))
			model = drain(t, model, cmd)
			if !strings.Contains(model.View().Content, "approval required: write_file") {
				t.Fatalf("no approval in %q", model.View().Content)
			}

			draft := "/approve-mode " + string(tc.mode)
			for _, r := range draft {
				model, cmd = model.Update(key(r, string(r)))
				if cmd != nil {
					drain(t, model, cmd)
					t.Fatalf("typing %q answered approval on %q before Enter", draft, r)
				}
			}
			view := model.View().Content
			lastLine := view[strings.LastIndex(view, "\n")+1:]
			if !strings.HasPrefix(lastLine, "> "+draft) {
				t.Fatalf("draft was altered: %q", view)
			}
			model, cmd = model.Update(key(tea.KeyEnter, ""))
			if cmd != nil || mode != tc.mode {
				t.Fatalf("submitting %q did not just change the mode: %q", draft, model.View().Content)
			}
			model, cmd = model.Update(key(tc.answer, string(tc.answer)))
			if cmd == nil {
				t.Fatalf("standalone %q did not answer the pending approval", tc.answer)
			}
			model = drain(t, model, cmd)
			if !strings.Contains(model.View().Content, "done") {
				t.Fatalf("approval did not resume: %q", model.View().Content)
			}
		})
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

func TestFilesystemApprovalShowsOperationAndPath(t *testing.T) {
	dir := t.TempDir()
	// code.Prepare canonicalizes symlinked temporary roots (notably /var on
	// macOS). Permission rules must be written against that same canonical
	// virtual path rather than the unresolved test path.
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		dir = resolved
	}
	if err := os.WriteFile(filepath.Join(dir, ".env"), []byte("TOKEN=x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "r", ToolName: "read_file", Input: json.RawMessage(`{"path":".env"}`)}}}},
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}},
	}})
	a, err := code.New(m, code.Config{
		Workdir: dir, ConfigDir: t.TempDir(), ApprovalMode: code.ModeAuto,
		DeepOptions: []deep.Option{deep.WithPermissions(deep.AskFor(deep.Read, filepath.Join(dir, ".env")))},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	model := tui.New(tui.Config{Agent: a, Workdir: dir})
	for _, r := range "read" {
		model, _ = model.Update(key(r, string(r)))
	}
	var cmd tea.Cmd
	model, cmd = model.Update(key(tea.KeyEnter, ""))
	model = drain(t, model, cmd)
	view := model.View().Content
	if !strings.Contains(view, "read access to ") || !strings.Contains(view, ".env needs approval") {
		t.Fatalf("approval does not identify its operation and file target: %q", view)
	}
}

func TestFilesystemApprovalDoesNotTruncateLongTarget(t *testing.T) {
	dir := t.TempDir()
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		dir = resolved
	}
	name := strings.Repeat("long  target ", 10) + "final.env"
	target := filepath.Join(dir, name)
	if err := os.WriteFile(target, []byte("TOKEN=x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "r", ToolName: "read_file", Input: json.RawMessage(`{"path":"` + name + `"}`)}}}},
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}},
	}})
	a, err := code.New(m, code.Config{
		Workdir: dir, ConfigDir: t.TempDir(), ApprovalMode: code.ModeAuto,
		DeepOptions: []deep.Option{deep.WithPermissions(deep.AskFor(deep.Read, target))},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	model := tui.New(tui.Config{Agent: a, Workdir: dir})
	for _, r := range "read" {
		model, _ = model.Update(key(r, string(r)))
	}
	var cmd tea.Cmd
	model, cmd = model.Update(key(tea.KeyEnter, ""))
	model = drain(t, model, cmd)
	view := model.View().Content
	if strings.Contains(view, "…") || !strings.Contains(view, "final.env") {
		t.Fatalf("long approval target was truncated or omitted: %q", view)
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

func TestForkThreadIDHookNamespacesHostForks(t *testing.T) {
	dir, conf := t.TempDir(), t.TempDir()
	reply := fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn}}
	m := fake.New(fake.Config{Steps: []fake.Step{reply}})
	a, err := code.New(m, code.Config{Workdir: dir, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	root, err := a.Invoke(context.Background(), "", deep.Prompt("start"))
	if err != nil {
		t.Fatal(err)
	}
	model := tui.New(tui.Config{
		Agent: a, Workdir: dir, Thread: root.Thread,
		ForkThreadID: func(thread, requested string) string {
			return thread + "/fork/" + requested
		},
	})
	for _, r := range "/fork branch" {
		model, _ = model.Update(key(r, string(r)))
	}
	var cmd tea.Cmd
	model, cmd = model.Update(key(tea.KeyEnter, ""))
	drain(t, model, cmd)
	info, err := a.Env.Store.Stat(context.Background(), root.Thread+"/fork/branch")
	if err != nil || info.Header.Parent != root.Thread {
		t.Fatalf("hooked fork header %+v err=%v", info.Header, err)
	}
}
