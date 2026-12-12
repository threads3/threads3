// Package tui is the Bubble Tea terminal interface for x/code.
package tui

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"math"
	"slices"
	"sort"
	"strings"
	"unicode"

	"charm.land/bubbles/v2/key"
	"charm.land/bubbles/v2/textarea"
	"charm.land/bubbles/v2/viewport"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/internal/toolflow"
	"github.com/threads3/threads3/log"
	code "github.com/threads3/threads3/x/code"
)

// Config configures one interactive coding session.
type Config struct {
	Agent        *code.Agent
	Workdir      string
	Thread       string
	ApprovalMode code.ApprovalMode
	Model        string
	// SetApprovalMode and SetModel rebuild the agent for the same session
	// store and return it. Nil means the corresponding /command is read-only.
	SetApprovalMode func(code.ApprovalMode) (*code.Agent, error)
	SetModel        func(string) (*code.Agent, error)
	// OnThreadChange runs synchronously when the active thread changes,
	// including when the first turn assigns an ID or /fork succeeds.
	OnThreadChange func(string)
	// ForkThreadID optionally maps the current thread and the user's requested
	// /fork argument to the durable ID that should be created. Hosts with a
	// service-side thread namespace can use this hook to keep operator-created
	// forks inside that namespace without giving the terminal shell knowledge
	// of the product's routing rules. The hook also receives an empty requested
	// ID for plain /fork; returning empty preserves x/code's random top-level
	// fork ID. A nonempty return value is passed to ForkSession unchanged.
	ForkThreadID func(thread, requested string) string
	// Commands are extension slash commands (without the leading slash). A
	// host-provided command with the same name as a built-in command replaces
	// that built-in, which lets embedding products own user-facing help text or
	// product-specific policy without scraping the rendered terminal.
	Commands map[string]func(string) string
}

type streamMsg struct {
	ev    agent.Event
	err   error
	end   bool
	retry string
}

type approvalItem struct {
	key    string
	nested string
	req    deep.ApprovalRequest
}

type uiModel struct {
	cfg    Config
	a      *code.Agent
	thread string
	lines  []string
	// input owns ordinary editing keys while the transcript owns page keys and
	// the mouse wheel. Keeping the two widgets separate is what allows typed
	// letters such as "j" and "k" to remain text instead of becoming viewport
	// navigation commands.
	input      textarea.Model
	transcript viewport.Model
	// transcriptFollow is explicit user intent rather than a measurement of the
	// current offset. Deriving it from AtBottom after a resize is ambiguous: a
	// growing multiline editor shrinks the viewport and can make the old bottom
	// offset look intentionally scrolled even though the user never scrolled.
	transcriptFollow bool
	running          bool
	// cancelling records that the user has requested cancellation but the stream
	// has not drained yet. The status row uses this instead of forcing hosts to
	// scrape and rewrite reverse-video terminal content for a standard TUI state.
	cancelling bool
	cancel     context.CancelFunc
	events     chan streamMsg
	pending    map[string]deep.ApprovalRequest
	order      []approvalItem
	decisions  map[string]deep.Decision
	paused     *agent.Result
	// responding means the input editor is collecting the operator-authored
	// successful result for the current approval, not a normal prompt. The mode
	// is explicit so an ordinary follow-up typed during an approval can never be
	// silently reinterpreted as fabricated tool output.
	responding bool
	text       strings.Builder
	queue      []code.QueuedMessage
	// retrying is user input accepted while the durable thread was still
	// completing an interrupted earlier turn. It is not durable input yet, so it
	// must participate in cancellation-recovery capacity accounting until the
	// recovery stream ends and the text either becomes durable or re-enters queue.
	retrying   string
	checkpoint string
	width      int
	height     int
	quitting   bool
}

var (
	userStyle = lipgloss.NewStyle().Foreground(lipgloss.Color("12")).Bold(true)
	toolStyle = lipgloss.NewStyle().Foreground(lipgloss.Color("8"))
	errStyle  = lipgloss.NewStyle().Foreground(lipgloss.Color("9"))
	helpStyle = lipgloss.NewStyle().Foreground(lipgloss.Color("10"))
)

// inputLogicalLineLimit matches the pinned textarea widget's internal
// 10,000-logical-row storage ceiling. The ceiling is acceptable as an explicit
// resource bound, but crossing it must never be silent: queueing and editing
// enforce the same accounting before the widget can truncate recovered input.
const inputLogicalLineLimit = 10000

// inputRecoveryLineLimit is one row below the widget ceiling. The spare row is
// the current draft row: all queued, retrying, and currently edited text must
// fit in the first 9,999 rows so cancellation recovery can always represent at
// least one more user-editable row without truncation.
const inputRecoveryLineLimit = inputLogicalLineLimit - 1

// New returns the Bubble Tea model. It is exported for snapshot tests.
func New(cfg Config) tea.Model {
	if cfg.ApprovalMode == "" {
		cfg.ApprovalMode = code.ModeAsk
	}
	m := &uiModel{
		cfg:              cfg,
		a:                cfg.Agent,
		thread:           cfg.Thread,
		input:            newInputEditor(100),
		transcript:       newTranscriptView(),
		pending:          map[string]deep.ApprovalRequest{},
		transcriptFollow: true,
		width:            100,
		height:           30,
	}
	m.line(helpStyle.Render("threads3 code — /help for commands; messages typed during a turn are queued"))
	m.layout()
	return m
}

// newInputEditor constructs the multiline input widget with deliberately plain
// styling. The transcript and status line already use color to separate roles;
// the editor stays visually quiet so pasted terminal output and slash commands
// remain readable in both light and dark terminals. Clipboard key bindings are
// disabled because bracketed paste reaches the widget as tea.PasteMsg directly;
// keeping ctrl+v bound would make the widget spawn clipboard commands that a
// host embedding the model cannot distinguish from agent-stream commands.
func newInputEditor(width int) textarea.Model {
	input := textarea.New()
	input.Prompt = "> "
	input.ShowLineNumbers = false
	input.DynamicHeight = true
	input.MinHeight = 1
	input.MaxHeight = 6
	// MaxHeight is only the visible window. It must not become a content cap:
	// textarea's zero MaxContentHeight fallback would reuse it as a six-line
	// input limit, while any lower visual-row cap can make replacement editing
	// delete selected text without accepting its replacement. The widget's own
	// 10,000-logical-line ceiling remains the outer resource bound.
	input.MaxContentHeight = math.MaxInt
	input.MaxWidth = 0
	var styles textarea.Styles
	styles.Cursor.Blink = true
	input.SetStyles(styles)
	input.SetVirtualCursor(false)
	input.Focus()
	input.SetWidth(width)
	keys := textarea.DefaultKeyMap()
	keys.Paste = key.Binding{}
	keys.CopySelection = key.Binding{}
	input.KeyMap = keys
	return input
}

// newTranscriptView constructs the scrollback widget. Soft wrapping is part of
// the correctness contract of the terminal UI: a long compiler error or patch
// line must remain readable instead of being silently clipped at the terminal
// edge. FillHeight keeps the status line anchored at the bottom even before
// the first turn produces enough output to fill the screen.
func newTranscriptView() viewport.Model {
	transcript := viewport.New()
	transcript.SoftWrap = true
	transcript.FillHeight = true
	transcript.MouseWheelEnabled = true
	return transcript
}

func (m *uiModel) Init() tea.Cmd { return nil }

func (m *uiModel) setThread(id string) {
	if id == "" || id == m.thread {
		return
	}
	m.thread = id
	if m.cfg.OnThreadChange != nil {
		m.cfg.OnThreadChange(id)
	}
}

func (m *uiModel) line(s string) {
	m.lines = append(m.lines, strings.Split(strings.TrimRight(s, "\n"), "\n")...)
	if len(m.lines) > 2000 {
		m.lines = append([]string(nil), m.lines[len(m.lines)-2000:]...)
	}
	m.syncTranscript()
}

func (m *uiModel) flushText() {
	if m.text.Len() == 0 {
		return
	}
	// Close the streaming buffer before line synchronizes the viewport. If line
	// runs first, transcriptContent still includes m.text as open output and the
	// viewport keeps both the committed line and the streaming copy after Reset.
	text := m.text.String()
	m.text.Reset()
	m.line(text)
}

func (m *uiModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width, m.height = msg.Width, msg.Height
		m.layout()
	case tea.PasteMsg:
		// Bracketed paste is input data even when it contains newlines. It must not
		// be split into terminal keypresses or mistaken for a sequence of submits.
		// Normalize every carriage return before the widget sanitizer: it treats a
		// bare CR as a newline, but without joining CRLF first each Windows line
		// ending would become two rows and pasted text would gain blank lines.
		msg.Content = strings.ReplaceAll(msg.Content, "\r\n", "\n")
		msg.Content = strings.ReplaceAll(msg.Content, "\r", "\n")
		if !m.canInsertLogicalLines(strings.Count(msg.Content, "\n")) {
			// Rejecting the paste before mutation keeps the existing draft intact. The
			// paste remains in the user's clipboard and can be retried after deleting
			// lines or after queued follow-ups have been submitted.
			m.line(errStyle.Render("input editor line capacity reached; paste not inserted"))
			return m, nil
		}
		m.input, _ = m.input.Update(msg)
		m.layout()
	case tea.MouseWheelMsg:
		// The mouse wheel is global scrollback navigation in this shell. Clicks are
		// deliberately not routed into the textarea: terminal text selection remains
		// more useful than a secondary click-to-position editing model.
		before := m.transcript.YOffset()
		m.transcript, _ = m.transcript.Update(msg)
		m.noteDirectionalScroll(msg.Button, before)
	case tea.KeyPressMsg:
		return m.key(msg)
	case streamMsg:
		return m.stream(msg)
	}
	return m, nil
}

// logicalLineCount counts textarea rows rather than bytes. Even an empty editor
// contributes one row because restoration always joins the current draft as a
// trailing part; counting it unconditionally reserves room for a one-line draft
// and therefore keeps later typing from overflowing the fixed widget storage.
func logicalLineCount(text string) int {
	return strings.Count(text, "\n") + 1
}

// restoredLogicalLines predicts the row count of the cancellation-recovery
// draft before input is accepted into the local queue or additional rows are
// pasted. Joining with one newline makes row counts additive, so this simple
// sum is exact for the normalized LF text stored by the textarea.
func (m *uiModel) restoredLogicalLines() int {
	total := logicalLineCount(m.input.Value())
	for _, q := range m.queue {
		total += logicalLineCount(q.Text)
	}
	if m.retrying != "" {
		total += logicalLineCount(m.retrying)
	}
	return total
}

// canInsertLogicalLines is deliberately conservative when text replaces a
// selection: it counts only rows added by the insertion and does not subtract
// rows that the selection might delete. Rejecting a borderline paste is safe
// and reversible because the source clipboard remains intact, while accepting
// one row too many would make later cancellation recovery lossy.
func (m *uiModel) canInsertLogicalLines(additional int) bool {
	return m.restoredLogicalLines()+additional <= inputRecoveryLineLimit
}

// layout keeps the three fixed regions consistent with the current terminal
// size: scrollback, one status row, and the dynamically sized editor. The input
// width is set before measuring it because soft wrapping can change its height.
func (m *uiModel) layout() {
	width := max(1, m.width)
	m.input.SetWidth(width)
	inputHeight := max(1, m.input.Height())
	m.transcript.SetWidth(width)
	m.transcript.SetHeight(max(1, m.height-inputHeight-1))
	m.syncTranscript()
}

// syncTranscript refreshes the viewport while preserving intentional scrollback
// navigation. New output follows the bottom only while transcriptFollow is active;
// once the user scrolls up, they can inspect earlier output without the terminal
// yanking the scrollback away on every streaming token.
func (m *uiModel) syncTranscript() {
	m.transcript.SetContent(m.transcriptContent())
	if m.transcriptFollow {
		m.transcript.GotoBottom()
	}
}

// noteDirectionalScroll updates follow intent only for real vertical scroll
// actions. Merely being at the bottom is not enough to infer intent because
// layout changes can move the boundary; conversely, wheeling back down to the
// bottom is an explicit request to follow live output again.
func (m *uiModel) noteDirectionalScroll(button tea.MouseButton, before int) {
	switch button {
	case tea.MouseWheelUp:
		if m.transcript.YOffset() < before {
			m.transcriptFollow = false
		}
	case tea.MouseWheelDown:
		if m.transcript.AtBottom() {
			m.transcriptFollow = true
		}
	}
}

// transcriptContent combines committed logical lines with the still-open
// streaming assistant message. The open message stays outside m.lines until a
// tool boundary or turn end so flushText remains the single place that decides
// how completed output is split and bounded.
func (m *uiModel) transcriptContent() string {
	var b strings.Builder
	for i, line := range m.lines {
		if i != 0 {
			b.WriteByte('\n')
		}
		b.WriteString(line)
	}
	if m.text.Len() != 0 {
		if len(m.lines) != 0 {
			b.WriteByte('\n')
		}
		b.WriteString(m.text.String())
	}
	return b.String()
}

func (m *uiModel) key(msg tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	key := tea.Key(msg)
	if len(m.pending) > 0 && !m.responding && m.input.Value() == "" {
		// Respond deliberately uses ctrl+r rather than another printable letter.
		// A printable shortcut would steal the first character of an ordinary
		// follow-up such as "run tests" and then submit the remainder as
		// fabricated successful tool output.
		if key.Mod&tea.ModCtrl != 0 && (key.Code == 'r' || key.Code == 'R') &&
			len(m.order) != 0 && slices.Contains(m.order[0].req.Allowed, deep.Respond) {
			m.responding = true
			m.line(helpStyle.Render("type the tool result to return without running the tool, then Enter; Escape leaves respond mode"))
			return m, nil
		}
		switch strings.ToLower(key.Text) {
		case "y":
			return m, m.answer(deep.Decision{Type: deep.Approve})
		case "n":
			return m, m.answer(deep.Decision{Type: deep.Reject})
		}
	}
	if key.Mod&tea.ModCtrl != 0 && (key.Code == 'c' || key.Code == 'C') {
		m.quitting = true
		if m.cancel != nil {
			m.cancel()
		}
		return m, tea.Quit
	}
	// Host-level keys are interpreted before widget keys. In particular, the
	// transcript must not receive ordinary letters because viewport's default
	// keymap binds letters such as j/k/f/b, which would corrupt normal typing.
	switch key.Code {
	case tea.KeyEnter:
		if key.Mod&(tea.ModShift|tea.ModAlt) != 0 {
			// Enter submits by default, while terminal encodings that distinguish
			// shift/alt+enter give users an explicit multiline editing escape hatch.
			if !m.canInsertLogicalLines(1) {
				m.line(errStyle.Render("input editor line capacity reached; newline not inserted"))
				return m, nil
			}
			// Match textarea's built-in newline behavior when text is selected.
			// InsertString is a low-level insertion API and does not consume the
			// active selection; without this explicit deletion the old selected
			// text would remain in the draft after shift/alt+enter.
			m.input.DeleteSelection()
			m.input.InsertString("\n")
			m.layout()
			return m, nil
		}
		rawText := m.input.Value()
		text := strings.TrimSpace(rawText)
		m.input.Reset()
		m.layout()
		if m.responding {
			if text == "" {
				m.line(errStyle.Render("respond requires a non-empty result; use n to reject instead"))
				return m, nil
			}
			m.responding = false
			// Unlike ordinary prompts, a respond answer is tool output verbatim.
			// Preserve leading/trailing whitespace the operator deliberately typed;
			// trimming is used only to reject a whitespace-only non-answer.
			return m, m.answer(deep.Decision{Type: deep.Respond, Message: rawText})
		}
		if text == "" {
			return m, nil
		}
		m.transcriptFollow = true
		m.transcript.GotoBottom()
		return m.submit(text)
	case tea.KeyPgUp:
		before := m.transcript.YOffset()
		m.transcript.PageUp()
		if m.transcript.YOffset() < before {
			m.transcriptFollow = false
		}
		return m, nil
	case tea.KeyPgDown:
		m.transcript.PageDown()
		if m.transcript.AtBottom() {
			m.transcriptFollow = true
		}
		return m, nil
	case tea.KeyEscape:
		if m.responding {
			// Keep the typed text visible as an ordinary draft rather than
			// deleting user input. It is not submitted as a tool result unless
			// the operator explicitly enters respond mode again.
			m.responding = false
			m.line(helpStyle.Render("respond mode cancelled"))
			return m, nil
		}
		if m.running && m.cancel != nil {
			m.cancelling = true
			m.cancel()
			m.restoreQueueToInput()
			m.line(errStyle.Render("cancelled; queued follow-ups returned to the editor"))
		}
		return m, nil
	}
	// Editing itself is synchronous. The only commands textarea can produce in
	// this configuration are clipboard/blink helpers, both of which are disabled
	// or replaced by the terminal cursor; intentionally dropping cmd keeps every
	// non-nil command returned by the host-level model reserved for agent streams.
	repairForwardDelete, beforeLines := m.forwardDeleteRepairNeeded(msg)
	m.input, _ = m.input.Update(msg)
	if repairForwardDelete && m.input.LineCount() != beforeLines {
		// bubbles v2.2.2 applies both branches of forward-delete in one keypress:
		// after deleting the final character of a row it immediately merges the
		// next row. A single Delete key must choose one edit, not two. When the
		// row count unexpectedly shrank, recreate the newline at the unchanged
		// cursor position, then return the cursor to the end of the original row.
		m.input.InsertString("\n")
		m.input.CursorUp()
		m.input.CursorEnd()
	}
	m.layout()
	return m, nil
}

// forwardDeleteRepairNeeded reports whether a forward-delete keypress starts
// inside a row rather than at its newline boundary. The textarea widget is
// allowed to merge rows when the cursor is already at the end of a row; this
// helper only detects the case where character deletion itself may move the
// cursor to that boundary and trigger the widget's erroneous second edit.
func (m *uiModel) forwardDeleteRepairNeeded(msg tea.KeyPressMsg) (bool, int) {
	beforeLines := m.input.LineCount()
	if m.input.HasSelection() || !key.Matches(msg, m.input.KeyMap.DeleteCharacterForward) {
		return false, beforeLines
	}
	rows := strings.Split(m.input.Value(), "\n")
	row := m.input.Line()
	if row < 0 || row >= len(rows) {
		return false, beforeLines
	}
	// textarea columns are rune indexes into logical rows, not byte offsets.
	return m.input.Column() < len([]rune(rows[row])), beforeLines
}

// restoreQueueToInput returns locally queued follow-ups to the editor after a
// user-initiated cancellation. The durable thread never saw these messages, so
// dropping them would lose user input; joining them in original order preserves
// the distinction between separate follow-ups without submitting them implicitly.
func (m *uiModel) restoreQueueToInput() {
	if len(m.queue) == 0 {
		return
	}
	var parts []string
	for _, q := range m.queue {
		parts = append(parts, q.Text)
	}
	text := strings.Join(append(parts, m.input.Value()), "\n")
	m.input.SetValue(text)
	m.input.MoveToEnd()
	m.queue = nil
	m.layout()
}

func (m *uiModel) submit(text string) (tea.Model, tea.Cmd) {
	if cmd, ok := code.ParseCommand(text); ok {
		return m.command(cmd)
	}
	if m.running {
		q := code.ParseQueuedInput(text)
		if q.Text == "" {
			return m, nil
		}
		if m.restoredLogicalLines()+logicalLineCount(q.Text) > inputRecoveryLineLimit {
			// Enter cleared the draft before submit discovered that the combined
			// recovery buffer would not fit. Put the original text back so the user
			// can wait, edit, or cancel without losing it.
			m.input.SetValue(text)
			m.input.MoveToEnd()
			m.layout()
			m.line(errStyle.Render("input editor line capacity reached; follow-up kept in the editor instead of queueing"))
			return m, nil
		}
		m.queue = append(m.queue, q)
		if q.Mode == code.QueueSteer {
			m.line(userStyle.Render("» queued guidance ") + q.Text)
		} else {
			m.line(userStyle.Render("» queued ") + q.Text)
		}
		return m, nil
	}
	m.line(userStyle.Render("» ") + text)
	return m, m.start(text)
}

func (m *uiModel) start(text string) tea.Cmd {
	a, thread := m.a, m.thread
	ready, err := a.InputReady(context.Background(), thread)
	if err != nil {
		m.line(errStyle.Render(err.Error()))
		return nil
	}
	if !ready {
		m.retrying = text
		return m.runStream(func(ctx context.Context, ch chan<- streamMsg) streamMsg {
			end := sendStream(ch, a.Stream(ctx, thread, agent.Input{}))
			end.retry = text
			if end.err == nil {
				end.err = ctx.Err()
			}
			return end
		})
	}
	withoutImages, images, err := code.ExpandMediaRefs(m.cfg.Workdir, text)
	if err != nil {
		m.line(errStyle.Render(err.Error()))
		return nil
	}
	expanded, err := code.ExpandFileRefs(m.cfg.Workdir, withoutImages)
	if err != nil {
		m.line(errStyle.Render(err.Error()))
		return nil
	}
	if cp, err := code.CreateCheckpoint(context.Background(), m.cfg.Workdir, "before user input"); err == nil {
		m.checkpoint = cp.ID
		m.line(toolStyle.Render("checkpoint " + cp.ID))
	} else {
		m.checkpoint = ""
	}
	msg := deep.UserText(expanded)
	msg.Content = append(msg.Content, images...)
	return m.runStream(func(ctx context.Context, ch chan<- streamMsg) streamMsg {
		return sendStream(ch, a.Stream(ctx, thread, deep.UserMessages(msg)))
	})
}

func (m *uiModel) runStream(run func(context.Context, chan<- streamMsg) streamMsg) tea.Cmd {
	ctx, cancel := context.WithCancel(context.Background())
	m.running, m.cancel = true, cancel
	ch := make(chan streamMsg, 256)
	m.events = ch
	go func() {
		defer cancel()
		ch <- run(ctx, ch)
	}()
	return waitStream(ch)
}

func sendStream(ch chan<- streamMsg, events iter.Seq2[agent.Event, error]) streamMsg {
	for ev, err := range events {
		if err != nil || ev.Kind == agent.EventResult {
			return streamMsg{ev: ev, err: err, end: true}
		}
		ch <- streamMsg{ev: ev}
	}
	return streamMsg{end: true}
}

func waitStream(ch <-chan streamMsg) tea.Cmd {
	return func() tea.Msg { return <-ch }
}

func (m *uiModel) stream(msg streamMsg) (tea.Model, tea.Cmd) {
	if msg.err != nil {
		m.line(errStyle.Render(msg.err.Error()))
	}
	if !msg.end {
		ev := msg.ev
		switch ev.Kind {
		case agent.EventTextDelta:
			m.text.WriteString(ev.Delta)
			m.syncTranscript()
		case agent.EventToolStart:
			m.flushText()
			if ev.Tool != nil {
				m.line(toolStyle.Render("→ " + ev.Tool.Name + " " + clip(string(ev.Tool.Input), 140)))
				if preview := diffPreview(ev.Tool.Name, ev.Tool.Input); preview != "" {
					m.line(preview)
				}
			}
		case agent.EventToolResult:
			m.flushText()
			if ev.Tool != nil {
				line := fmt.Sprintf("✓ %s (%s) %s", ev.Tool.Name, ev.Tool.Duration.Round(1000000), clip(ev.Tool.Output, 180))
				if ev.Tool.IsError {
					line = errStyle.Render("✗ " + line)
				} else {
					line = toolStyle.Render(line)
				}
				m.line(line)
			}
		}
		return m, waitStream(m.events)
	}
	m.flushText()
	m.running = false
	m.cancelling = false
	m.cancel = nil
	m.events = nil
	res := msg.ev.Result
	if res != nil {
		m.setThread(res.Thread)
		if msg.err == nil && res.Status == agent.StatusPaused {
			m.paused = res
			m.pending = deep.Requests(res)
			m.decisions = map[string]deep.Decision{}
			m.order = approvalOrder(m.pending)
			m.showApproval()
		}
	}
	if msg.retry != "" {
		// The recovery result moves retrying text into the ordinary queue. Clear the
		// separate marker first so capacity accounting never counts the same input
		// twice while the turn result is being applied.
		m.retrying = ""
		m.queue = append([]code.QueuedMessage{{Text: msg.retry, Mode: code.QueueFollowUp}}, m.queue...)
	}
	if msg.err != nil {
		m.restoreQueueToInput()
	} else if res != nil && res.Status == agent.StatusReady && len(m.queue) > 0 {
		q := m.queue[0]
		m.queue = m.queue[1:]
		if msg.retry == "" {
			m.line(userStyle.Render("» ") + q.Text)
		}
		return m, m.start(q.Text)
	} else if msg.retry != "" && len(m.pending) == 0 {
		m.restoreQueueToInput()
	}
	return m, nil
}

func approvalOrder(reqs map[string]deep.ApprovalRequest) []approvalItem {
	keys := sortedKeys(reqs)
	var out []approvalItem
	for _, key := range keys {
		req := reqs[key]
		if len(req.Nested) == 0 {
			out = append(out, approvalItem{key: key, req: req})
			continue
		}
		for _, nested := range sortedKeys(req.Nested) {
			out = append(out, approvalItem{key: key, nested: nested, req: req.Nested[nested]})
		}
	}
	return out
}

// approvalText removes terminal control characters from attacker-influenced
// approval details. Workspace filenames may contain newlines or escape bytes on
// Unix; rendering them raw could insert a fake transcript line or manipulate the
// terminal exactly while a reviewer is deciding whether to trust that path.
// Printable Unicode is preserved, and controls are replaced rather than dropped
// so concatenation cannot create a different-looking path silently.
func approvalText(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return '�'
		}
		return r
	}, s)
}

func (m *uiModel) showApproval() {
	if len(m.order) == 0 {
		return
	}
	r := m.order[0].req
	// Middleware-generated approvals do not always have the original tool input:
	// filesystem permission prompts, for example, carry a human-oriented
	// operation/path description. Policy approvals instead have a generic
	// description plus the decisive arguments. Show both pieces when both exist,
	// and do not clip or whitespace-normalize them: the exact target is the
	// security decision itself, and truncation or collapsed spaces can make two
	// different paths or commands indistinguishable. The soft-wrapping transcript
	// owns presentation of long details.
	detail := approvalText(r.Description)
	if args := approvalText(string(r.Args)); len(args) != 0 && string(r.Args) != "null" {
		if detail != "" {
			detail += " "
		}
		detail += args
	}
	actions := "y approve / n reject"
	if slices.Contains(r.Allowed, deep.Respond) {
		actions += " / ctrl+r respond"
	}
	m.line(errStyle.Render(fmt.Sprintf("approval required: %s %s — %s", r.Tool, detail, actions)))
}

func (m *uiModel) answer(d deep.Decision) tea.Cmd {
	if len(m.order) == 0 {
		return nil
	}
	cur := m.order[0]
	m.order = m.order[1:]
	m.decisions[cur.key+"\x00"+cur.nested] = d
	if len(m.order) > 0 {
		m.showApproval()
		return nil
	}
	answers := map[string]any{}
	for key, req := range m.pending {
		if len(req.Nested) == 0 {
			answers[key] = m.decisions[key+"\x00"]
			continue
		}
		nested := make(map[string]deep.Decision, len(req.Nested))
		for id := range req.Nested {
			nested[id] = m.decisions[key+"\x00"+id]
		}
		answers[key] = nested
	}
	m.pending = nil
	m.paused = nil
	a, thread := m.a, m.thread
	return m.runStream(func(ctx context.Context, ch chan<- streamMsg) streamMsg {
		return sendStream(ch, a.ResumeStream(ctx, thread, answers))
	})
}

func (m *uiModel) command(cmd code.Command) (tea.Model, tea.Cmd) {
	if fn := m.cfg.Commands[cmd.Name]; fn != nil {
		m.line(fn(cmd.Args))
		return m, nil
	}
	if m.running && (cmd.Name == "fork" || cmd.Name == "undo" || ((cmd.Name == "model" || cmd.Name == "approve-mode") && cmd.Args != "")) {
		m.line(errStyle.Render("/" + cmd.Name + " is unavailable while a turn is running"))
		return m, nil
	}
	switch cmd.Name {
	case "help":
		m.line(helpStyle.Render("/model [spec] /compact /cost /approve-mode [plan|ask|auto|yolo] /undo /tree /fork [id] — extension commands: " + strings.Join(sortedKeys(m.cfg.Commands), ", ")))
		m.line(helpStyle.Render("editing: arrows/ctrl+a/e/u/k/w edit text; shift/alt+enter inserts a newline; pgup/pgdn or mouse wheel scrolls output"))
	case "cost":
		var u *code.UsageSummary
		var err error
		if m.thread == "" {
			u = &code.UsageSummary{}
		} else {
			u, err = m.a.ThreadUsage(context.Background(), m.thread)
		}
		if err != nil {
			m.line(errStyle.Render(err.Error()))
		} else {
			m.line(fmt.Sprintf("usage: %d input, %d output tokens, $%.6f (%d unknown calls)", u.Total.InputTokens, u.Total.OutputTokens, u.CostUSD, u.UnknownCall))
		}
	case "approve-mode":
		if cmd.Args == "" {
			m.line("approval mode: " + string(m.cfg.ApprovalMode))
		} else if m.cfg.SetApprovalMode == nil {
			m.line(errStyle.Render("approval mode cannot be changed by this host"))
		} else if err := m.checkApprovalModeChange(); err != nil {
			m.line(errStyle.Render(err.Error()))
		} else if a, err := m.cfg.SetApprovalMode(code.ApprovalMode(strings.ToLower(cmd.Args))); err != nil {
			m.line(errStyle.Render(err.Error()))
		} else {
			m.a = a
			m.cfg.ApprovalMode = code.ApprovalMode(strings.ToLower(cmd.Args))
			m.line("approval mode: " + cmd.Args)
		}
	case "model":
		if cmd.Args == "" {
			m.line("model: " + cmp.Or(m.cfg.Model, "default"))
		} else if m.cfg.SetModel == nil {
			m.line(errStyle.Render("model cannot be changed by this host"))
		} else if a, err := m.cfg.SetModel(cmd.Args); err != nil {
			m.line(errStyle.Render(err.Error()))
		} else {
			m.a = a
			m.cfg.Model = cmd.Args
			m.line("model: " + cmd.Args)
		}
	case "compact":
		if m.running {
			m.queue = append(m.queue, code.QueuedMessage{Text: "Call compact_conversation now with a complete summary of the work so far, then briefly confirm compaction.", Mode: code.QueueFollowUp})
			m.line("compaction queued")
		} else {
			return m, m.start("Call compact_conversation now with a complete summary of the work so far, then briefly confirm compaction.")
		}
	case "tree":
		tree, err := m.a.Env.SessionTree(context.Background())
		if err != nil {
			m.line(errStyle.Render(err.Error()))
		} else {
			m.line(tree)
		}
	case "fork":
		requested := cmd.Args
		if m.cfg.ForkThreadID != nil {
			requested = m.cfg.ForkThreadID(m.thread, requested)
		}
		id, err := m.a.ForkSession(context.Background(), m.thread, requested)
		if err != nil {
			m.line(errStyle.Render("fork: " + err.Error()))
		} else {
			m.setThread(id)
			m.line("forked to " + id)
		}
	case "undo":
		id := cmd.Args
		if id == "" {
			id = m.checkpoint
			if id == "" {
				m.line(errStyle.Render("undo: no checkpoint was created for the latest turn"))
				return m, nil
			}
		}
		if err := code.UndoCheckpoint(context.Background(), m.cfg.Workdir, id); err != nil {
			m.line(errStyle.Render("undo: " + err.Error()))
		} else {
			m.checkpoint = ""
			m.line("restored checkpoint " + id)
		}
	default:
		m.line(errStyle.Render("unknown command /" + cmd.Name))
	}
	return m, nil
}

func (m *uiModel) checkApprovalModeChange() error {
	if m.thread == "" {
		return nil
	}
	entries, err := m.a.Entries(context.Background(), m.thread)
	if err != nil || len(entries) == 0 {
		return err
	}
	for _, entry := range entries {
		if !log.VersionChange.Is(entry) {
			continue
		}
		v, err := log.VersionChange.Decode(entry)
		if err != nil {
			return err
		}
		if v.ChangeID == toolflow.ChangeID && v.Version == 2 {
			return nil
		}
	}
	return fmt.Errorf("approval mode cannot be changed for sessions created before policy decisions were journaled")
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func diffPreview(name string, raw json.RawMessage) string {
	if name != "edit_file" && name != "write_file" {
		return ""
	}
	var in struct {
		Path string `json:"path"`
		File string `json:"file_path"`
		Old  string `json:"old_string"`
		New  string `json:"new_string"`
		Body string `json:"content"`
	}
	if json.Unmarshal(raw, &in) != nil {
		return ""
	}
	path := cmp.Or(in.Path, in.File)
	var b strings.Builder
	if path != "" {
		b.WriteString("  " + path + "\n")
	}
	write := func(prefix, text string, n int) {
		for i, line := range strings.Split(text, "\n") {
			if i >= n {
				b.WriteString("  …\n")
				return
			}
			b.WriteString("  " + prefix + line + "\n")
		}
	}
	if name == "edit_file" {
		write("- ", in.Old, 8)
		write("+ ", in.New, 8)
	} else {
		write("+ ", in.Body, 12)
	}
	return strings.TrimRight(b.String(), "\n")
}

func clip(s string, n int) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

func (m *uiModel) View() tea.View {
	// View is intentionally side-effect free; every mutation path that can change
	// terminal dimensions, editor height, or transcript content calls layout first.
	var b strings.Builder
	b.WriteString(m.transcript.View())
	b.WriteByte('\n')
	status := "ready"
	if m.running {
		status = "running"
	}
	if m.cancelling {
		status = "cancelled"
	}
	if len(m.pending) > 0 {
		status = "approval"
	}
	if len(m.queue) > 0 {
		status += fmt.Sprintf(" · %d queued", len(m.queue))
	}
	if !m.transcript.AtBottom() {
		status += " · scrolled"
	}
	b.WriteString(lipgloss.NewStyle().Reverse(true).Render(" "+status+" ") + "\n")
	b.WriteString(m.input.View())
	view := tea.NewView(b.String())
	// The textarea uses the terminal cursor rather than painting a reverse-video
	// proxy into its content. Its coordinates are relative to the editor widget,
	// so shift them below the transcript and status rows. Keeping the cursor out
	// of the text stream also keeps snapshot tests and host-side draft inspection
	// free of cursor-control bytes.
	if cursor := m.input.Cursor(); cursor != nil {
		shifted := *cursor
		shifted.Y += m.transcript.Height() + 1
		view.Cursor = &shifted
	}
	view.MouseMode = tea.MouseModeCellMotion
	return view
}

// Run starts the interactive program.
func Run(ctx context.Context, cfg Config, opts ...tea.ProgramOption) error {
	opts = append([]tea.ProgramOption{tea.WithContext(ctx)}, opts...)
	_, err := tea.NewProgram(New(cfg), opts...).Run()
	return err
}
