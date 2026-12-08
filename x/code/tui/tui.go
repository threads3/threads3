// Package tui is the Bubble Tea terminal interface for x/code.
package tui

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"sort"
	"strings"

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
	// Commands are extension slash commands (without the leading slash).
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
	cfg        Config
	a          *code.Agent
	thread     string
	lines      []string
	input      string
	running    bool
	cancel     context.CancelFunc
	events     chan streamMsg
	pending    map[string]deep.ApprovalRequest
	order      []approvalItem
	decisions  map[string]deep.Decision
	paused     *agent.Result
	text       strings.Builder
	queue      []code.QueuedMessage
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

// New returns the Bubble Tea model. It is exported for snapshot tests.
func New(cfg Config) tea.Model {
	if cfg.ApprovalMode == "" {
		cfg.ApprovalMode = code.ModeAsk
	}
	m := &uiModel{cfg: cfg, a: cfg.Agent, thread: cfg.Thread, pending: map[string]deep.ApprovalRequest{}, width: 100, height: 30}
	m.line(helpStyle.Render("threads3 code — /help for commands; messages typed during a turn are queued"))
	return m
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
}

func (m *uiModel) flushText() {
	if m.text.Len() == 0 {
		return
	}
	m.line(m.text.String())
	m.text.Reset()
}

func (m *uiModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width, m.height = msg.Width, msg.Height
	case tea.KeyPressMsg:
		return m.key(msg)
	case streamMsg:
		return m.stream(msg)
	}
	return m, nil
}

func (m *uiModel) key(msg tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	key := tea.Key(msg)
	if len(m.pending) > 0 && m.input == "" {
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
	switch key.Code {
	case tea.KeyEnter:
		text := strings.TrimSpace(m.input)
		m.input = ""
		if text == "" {
			return m, nil
		}
		return m.submit(text)
	case tea.KeyBackspace:
		if len(m.input) > 0 {
			r := []rune(m.input)
			m.input = string(r[:len(r)-1])
		}
	case tea.KeyEscape:
		if m.running && m.cancel != nil {
			m.cancel()
			m.restoreQueueToInput()
			m.line(errStyle.Render("cancelled; queued follow-ups returned to the editor"))
		}
	default:
		if key.Text != "" {
			m.input += key.Text
		}
	}
	return m, nil
}

func (m *uiModel) restoreQueueToInput() {
	if len(m.queue) == 0 {
		return
	}
	var parts []string
	for _, q := range m.queue {
		parts = append(parts, q.Text)
	}
	m.input = strings.Join(append(parts, m.input), "\n")
	m.queue = nil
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

func (m *uiModel) showApproval() {
	if len(m.order) == 0 {
		return
	}
	r := m.order[0].req
	m.line(errStyle.Render(fmt.Sprintf("approval required: %s %s — y approve / n reject", r.Tool, clip(string(r.Args), 140))))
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
	if m.running && (cmd.Name == "fork" || cmd.Name == "undo" || ((cmd.Name == "model" || cmd.Name == "approve-mode") && cmd.Args != "")) {
		m.line(errStyle.Render("/" + cmd.Name + " is unavailable while a turn is running"))
		return m, nil
	}
	switch cmd.Name {
	case "help":
		m.line(helpStyle.Render("/model [spec] /compact /cost /approve-mode [plan|ask|auto|yolo] /undo /tree /fork [id] — extension commands: " + strings.Join(sortedKeys(m.cfg.Commands), ", ")))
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
		id, err := m.a.ForkSession(context.Background(), m.thread, cmd.Args)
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
		if fn := m.cfg.Commands[cmd.Name]; fn != nil {
			m.line(fn(cmd.Args))
		} else {
			m.line(errStyle.Render("unknown command /" + cmd.Name))
		}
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
	height := m.height - 5
	if height < 1 {
		height = 1
	}
	start := max(0, len(m.lines)-height)
	var b strings.Builder
	for _, l := range m.lines[start:] {
		b.WriteString(l + "\n")
	}
	if m.text.Len() > 0 {
		b.WriteString(m.text.String() + "\n")
	}
	status := "ready"
	if m.running {
		status = "running"
	}
	if len(m.pending) > 0 {
		status = "approval"
	}
	if len(m.queue) > 0 {
		status += fmt.Sprintf(" · %d queued", len(m.queue))
	}
	b.WriteString(lipgloss.NewStyle().Reverse(true).Render(" "+status+" ") + "\n")
	b.WriteString("> " + m.input)
	return tea.NewView(b.String())
}

// Run starts the interactive program.
func Run(ctx context.Context, cfg Config, opts ...tea.ProgramOption) error {
	opts = append([]tea.ProgramOption{tea.WithContext(ctx)}, opts...)
	_, err := tea.NewProgram(New(cfg), opts...).Run()
	return err
}
