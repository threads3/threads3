package tui_test

import (
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/threads3/threads3/integrations/model/fake"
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
