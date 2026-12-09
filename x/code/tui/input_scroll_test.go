package tui

import (
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	code "github.com/threads3/threads3/x/code"
)

// press sends one key through the same host-level key path as a terminal. Tests
// use this helper rather than mutating textarea state directly so regressions in
// the interception order (approval shortcuts, scrolling, submit, then editing)
// are covered together with the editing behavior itself.
func press(model *uiModel, code rune, text string) {
	model.key(tea.KeyPressMsg{Code: code, Text: text})
}

// TestInputEditorSupportsCursorEditingAndPastedMultiline pins the two editor
// regressions that motivated replacing append-only input: insertion must happen
// at the cursor rather than at EOF, and bracketed paste must preserve embedded
// newlines without being interpreted as repeated submits. The eight-line paste
// also proves that the six-row visible window is not a six-line input cap.
func TestInputEditorSupportsCursorEditingAndPastedMultiline(t *testing.T) {
	m := New(Config{}).(*uiModel)
	for _, r := range "hello" {
		press(m, r, string(r))
	}
	press(m, tea.KeyLeft, "")
	press(m, tea.KeyLeft, "")
	press(m, 'X', "X")
	if got := m.input.Value(); got != "helXlo" {
		t.Fatalf("edited value %q, want helXlo", got)
	}

	m.input.MoveToEnd()
	m.Update(tea.PasteMsg{Content: "\nfirst pasted line\nsecond pasted line\nthird\nfourth\nfifth\nsixth\nseventh"})
	want := "helXlo\nfirst pasted line\nsecond pasted line\nthird\nfourth\nfifth\nsixth\nseventh"
	if got := m.input.Value(); got != want {
		t.Fatalf("pasted value %q, want %q", got, want)
	}
	if height := m.input.Height(); height != 6 {
		t.Fatalf("dynamic input height %d did not grow to the six-row viewport cap", height)
	}

	m.input.Reset()
	m.Update(tea.PasteMsg{Content: "windows first\r\nwindows second"})
	if got := m.input.Value(); got != "windows first\nwindows second" {
		t.Fatalf("CRLF paste normalized to %q", got)
	}
}

// TestTranscriptSoftWrapsAndPreservesUserScrollPosition pins the transcript
// contract independently of shell width: long output remains readable through
// soft wrapping, streaming output does not steal an intentional scrollback
// position, and an explicit new submission still returns the user to live output.
func TestTranscriptSoftWrapsAndPreservesUserScrollPosition(t *testing.T) {
	m := New(Config{}).(*uiModel)
	m.Update(tea.WindowSizeMsg{Width: 24, Height: 10})
	m.line("0123456789abcdefghijklmnopqrstuvwxyz")
	if got := m.transcript.TotalLineCount(); got < 2 {
		t.Fatalf("long transcript line was not soft wrapped: total visual lines %d", got)
	}

	for range 20 {
		m.line("transcript line")
	}
	bottomOffset := m.transcript.YOffset()
	m.key(tea.KeyPressMsg{Code: tea.KeyPgUp})
	scrolledOffset := m.transcript.YOffset()
	if scrolledOffset >= bottomOffset {
		t.Fatalf("pgup did not scroll up: bottom %d, now %d", bottomOffset, scrolledOffset)
	}
	// Use the still-open streaming buffer rather than a committed line so the test
	// follows the same refresh path as incremental assistant tokens.
	m.text.WriteString("new streaming output")
	m.syncTranscript()
	if got := m.transcript.YOffset(); got != scrolledOffset {
		t.Fatalf("new output moved an intentional scroll position from %d to %d", scrolledOffset, got)
	}

	for _, r := range "/cost" {
		press(m, r, string(r))
	}
	m.key(tea.KeyPressMsg{Code: tea.KeyEnter})
	if !m.transcript.AtBottom() {
		t.Fatal("submitting user input did not return the transcript to the bottom")
	}
}

// TestViewUsesTerminalCursorAndEnablesMouseWheel guards the embedding contract:
// cursor placement is declarative terminal state rather than ANSI bytes embedded
// in content, while mouse wheel events are requested through the v2 view mode.
func TestViewUsesTerminalCursorAndEnablesMouseWheel(t *testing.T) {
	m := New(Config{}).(*uiModel)
	m.Update(tea.WindowSizeMsg{Width: 40, Height: 8})
	press(m, 'x', "x")
	view := m.View()
	if rows := strings.Count(view.Content, "\n") + 1; rows != 8 {
		t.Fatalf("rendered %d rows, want exactly the 8-row terminal height", rows)
	}
	if view.MouseMode != tea.MouseModeCellMotion {
		t.Fatalf("mouse mode %v, want cell motion", view.MouseMode)
	}
	if view.Cursor == nil {
		t.Fatal("terminal cursor position was not reported")
	}
	if wantY := m.transcript.Height() + 1; view.Cursor.Y != wantY {
		t.Fatalf("cursor y %d, want editor row %d", view.Cursor.Y, wantY)
	}
	lastLine := view.Content[strings.LastIndex(view.Content, "\n")+1:]
	if strings.Contains(lastLine, "\x1b[7m") {
		t.Fatalf("editor line contains a reverse-video virtual cursor: %q", lastLine)
	}
}

// TestRestoreQueueToInputDoesNotTruncateAcceptedFollowUps reproduces the
// cancellation edge case where two previously accepted 100-row follow-ups must
// remain intact when joined into one multiline draft. Cancellation is recovery
// of user-owned input, not new input acceptance, so it must never silently drop
// the tail merely because the combined draft is large.
func TestRestoreQueueToInputDoesNotTruncateAcceptedFollowUps(t *testing.T) {
	m := New(Config{}).(*uiModel)
	hundredRows := strings.Repeat("queued\n", 99) + "queued"
	m.queue = []code.QueuedMessage{{Text: hundredRows}, {Text: hundredRows}}
	m.input.SetValue("draft")
	m.restoreQueueToInput()
	want := hundredRows + "\n" + hundredRows + "\ndraft"
	if got := m.input.Value(); got != want {
		t.Fatalf("restored input length %d, want %d", len(got), len(want))
	}
}

// TestTranscriptKeepsFollowingWhenInputGrowthShrinksViewport reproduces the
// layout-ordering bug in which a bottom-aligned transcript becomes "scrolled"
// only because a growing multiline draft reduces the transcript height. The
// user never scrolled, so later streaming output must still follow the bottom.
func TestTranscriptKeepsFollowingWhenInputGrowthShrinksViewport(t *testing.T) {
	m := New(Config{}).(*uiModel)
	m.Update(tea.WindowSizeMsg{Width: 40, Height: 10})
	for range 30 {
		m.line("output line")
	}
	if !m.transcript.AtBottom() {
		t.Fatal("test setup did not reach the transcript bottom")
	}
	m.Update(tea.PasteMsg{Content: "draft\nsecond row"})
	m.text.WriteString("new streaming output")
	m.syncTranscript()
	if !m.transcript.AtBottom() {
		t.Fatal("input growth disabled transcript following without user scrolling")
	}
}

// TestRecoveredDraftReplacementDoesNotLoseSelection reproduces the over-cap
// editing case: after recovery, selecting the final character and typing a
// replacement must replace it rather than deleting it and then rejecting the
// insertion. Recovery can legitimately produce a draft larger than a paste
// acceptance cap because the fragments were accepted independently.
func TestRecoveredDraftReplacementDoesNotLoseSelection(t *testing.T) {
	m := New(Config{}).(*uiModel)
	hundredRows := strings.Repeat("queued\n", 99) + "queued"
	m.queue = []code.QueuedMessage{{Text: hundredRows}, {Text: hundredRows}}
	m.input.SetValue("draft")
	m.restoreQueueToInput()
	m.key(tea.KeyPressMsg{Code: tea.KeyLeft, Mod: tea.ModShift})
	press(m, 'x', "x")
	if got := m.input.Value(); !strings.HasSuffix(got, "drafx") {
		t.Fatalf("replacement did not preserve recovered draft suffix: %q", got[len(got)-20:])
	}
}
