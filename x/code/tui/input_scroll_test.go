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

// TestPasteAtEditorLineCeilingIsRejectedIntact pins the explicit resource-bound
// behavior: the editor keeps one of the textarea's 10,000 rows in reserve for
// cancellation recovery, so a 10,000-row paste is rejected before mutation
// instead of being silently truncated later. The clipboard can be pasted again
// after the user makes room, while the existing draft is never damaged.
func TestPasteAtEditorLineCeilingIsRejectedIntact(t *testing.T) {
	m := New(Config{}).(*uiModel)
	full := strings.Repeat("paste\n", 9999) + "paste"
	m.Update(tea.PasteMsg{Content: full})
	if got := m.input.Value(); got != "" {
		t.Fatalf("over-capacity paste was partially accepted: %d bytes", len(got))
	}
	if view := m.View().Content; !strings.Contains(view, "line capacity reached") {
		t.Fatalf("capacity rejection was not explained in view %q", view)
	}
}

// TestQueueAtEditorLineCeilingKeepsFollowUpInEditor covers the exact dangerous
// shape from cancellation recovery: even if a 10,000-row follow-up is already
// present in the editor, it cannot be queued because cancellation recovery
// reserves room for the current draft. This is defense in depth behind paste
// admission: refusing the queue operation must keep that text in the editor
// rather than accepting it and truncating the later recovery.
func TestQueueAtEditorLineCeilingKeepsFollowUpInEditor(t *testing.T) {
	m := New(Config{}).(*uiModel)
	m.running = true
	full := strings.Repeat("queued\n", 9999) + "queued"
	// SetValue deliberately bypasses paste-time admission so this test exercises
	// the queue accounting itself rather than the independent single-draft limit.
	m.input.SetValue(full)
	m.key(tea.KeyPressMsg{Code: tea.KeyEnter})
	if len(m.queue) != 0 {
		t.Fatalf("over-capacity follow-up was queued: %d entries", len(m.queue))
	}
	if got := m.input.Value(); got != full {
		t.Fatalf("rejected follow-up was not kept in the editor: got %d bytes, want %d", len(got), len(full))
	}
}

// TestCancellationRestoreAtEditorLineCeiling exercises the largest recovery
// state the explicit accounting permits: 9,998 queued rows plus the reserved
// one-row draft, for 9,999 total rows. The draft survives cancellation exactly,
// and inserting another row is rejected before the widget can truncate anything.
func TestCancellationRestoreAtEditorLineCeiling(t *testing.T) {
	m := New(Config{}).(*uiModel)
	m.running = true
	queued := strings.Repeat("queued\n", 9997) + "queued"
	m.Update(tea.PasteMsg{Content: queued})
	if got := m.input.Value(); got != queued {
		t.Fatalf("9998-row paste was not accepted: got %d bytes, want %d", len(got), len(queued))
	}
	m.key(tea.KeyPressMsg{Code: tea.KeyEnter})
	if len(m.queue) != 1 {
		t.Fatalf("boundary follow-up was not queued: %d entries", len(m.queue))
	}
	for _, r := range "draft" {
		press(m, r, string(r))
	}
	m.restoreQueueToInput()
	if got := m.input.Value(); !strings.HasSuffix(got, "\ndraft") {
		t.Fatalf("unsent draft lost at editor ceiling: suffix %q", got[len(got)-40:])
	}
	m.key(tea.KeyPressMsg{Code: tea.KeyEnter, Mod: tea.ModShift})
	if got := m.input.Value(); !strings.HasSuffix(got, "\ndraft") {
		t.Fatalf("over-capacity newline mutated the recovered draft: suffix %q", got[len(got)-40:])
	}
}

// TestRetryingInputParticipatesInLineAccounting covers the other way text can
// be outside durable storage during cancellation: input submitted while an
// interrupted earlier turn is still being recovered. Follow-ups typed during
// that recovery must share the same fixed recovery budget, otherwise prepending
// the retry at stream end could overflow the editor and truncate the draft.
func TestRetryingInputParticipatesInLineAccounting(t *testing.T) {
	m := New(Config{}).(*uiModel)
	m.running = true
	m.retrying = logicalRows(5000, "retry")
	m.queue = []code.QueuedMessage{{Text: logicalRows(4000, "queued"), Mode: code.QueueFollowUp}}

	m.input.SetValue(logicalRows(998, "next"))
	m.key(tea.KeyPressMsg{Code: tea.KeyEnter})
	if len(m.queue) != 2 {
		t.Fatalf("follow-up within shared recovery budget was not queued: %d entries", len(m.queue))
	}

	m.input.SetValue("extra")
	m.key(tea.KeyPressMsg{Code: tea.KeyEnter})
	if len(m.queue) != 2 {
		t.Fatalf("follow-up beyond shared recovery budget was queued: %d entries", len(m.queue))
	}
	if got := m.input.Value(); got != "extra" {
		t.Fatalf("rejected follow-up was not kept in the editor: %q", got)
	}
}

func logicalRows(n int, prefix string) string {
	return strings.Repeat(prefix+"\n", n-1) + prefix
}

// TestFlushTextDoesNotDuplicateStreamedAssistantText reproduces the real-terminal
// rendering regression in which one short assistant reply appeared twice: once
// as a committed transcript line and once as the still-open streaming buffer.
func TestFlushTextDoesNotDuplicateStreamedAssistantText(t *testing.T) {
	m := New(Config{}).(*uiModel)
	m.text.WriteString("assistant reply")
	m.flushText()
	// Inspect the viewport's last synchronized content rather than recomputing
	// transcriptContent: the regression is stale viewport content left behind
	// when the open stream buffer is reset after synchronization.
	content := m.transcript.GetContent()
	if got := strings.Count(content, "assistant reply"); got != 1 {
		t.Fatalf("assistant reply rendered %d times in viewport %q", got, content)
	}
}

// TestForwardDeleteAtLineEndDoesNotJoinInSameKeypress pins editor expectations
// for a nonfinal line: one Delete keypress may remove the final character or
// may remove the newline when the line is already empty at the cursor, but it
// must not do both at once.
func TestForwardDeleteAtLineEndDoesNotJoinInSameKeypress(t *testing.T) {
	m := New(Config{}).(*uiModel)
	m.input.SetValue("ab\ncd")
	m.input.MoveToBegin()
	m.input.SetCursorColumn(1)
	m.key(tea.KeyPressMsg{Code: tea.KeyDelete})
	if got, want := m.input.Value(), "a\ncd"; got != want {
		t.Fatalf("forward delete joined lines in one keypress: got %q, want %q", got, want)
	}
}

// TestForwardDeleteAtLineEndStillDeletesNewline preserves the intended second
// case: when the cursor was already at the row boundary before the keypress,
// Delete is explicitly editing the newline and may join the next row.
func TestForwardDeleteAtLineEndStillDeletesNewline(t *testing.T) {
	m := New(Config{}).(*uiModel)
	m.input.SetValue("a\ncd")
	m.input.MoveToBegin()
	m.input.CursorEnd()
	m.key(tea.KeyPressMsg{Code: tea.KeyDelete})
	if got, want := m.input.Value(), "acd"; got != want {
		t.Fatalf("forward delete at existing line boundary: got %q, want %q", got, want)
	}
}

// TestNewlineShortcutReplacesSelection ensures the host-level shift/alt+enter
// path has the same selection semantics as textarea's built-in newline key:
// the newline replaces selected text instead of leaving the selection behind.
func TestNewlineShortcutReplacesSelection(t *testing.T) {
	m := New(Config{}).(*uiModel)
	m.input.SetValue("abc")
	m.input.SelectAll()
	m.key(tea.KeyPressMsg{Code: tea.KeyEnter, Mod: tea.ModShift})
	press(m, 'x', "x")
	if got, want := m.input.Value(), "\nx"; got != want {
		t.Fatalf("newline shortcut kept stale selection: got %q, want %q", got, want)
	}
}
