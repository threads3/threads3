package agentkit

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sync"

	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/session"
)

// SessionLog records what the model sees into a session log, as a side
// channel next to the kernel thread ("model-visible means logged"): before
// every model call it appends the entries that make the session's view of
// the thread's branch equal the request — Model (model and settings),
// System (prompt and tools) and the messages — and after every model step
// the reply as committed. Every request is then reconstructable with
// session.Load / session.BuildView.
//
// Messages are recorded as differences: new messages are appended; a
// request-only change by middleware (a cleared tool result, a dropped
// message) becomes a ContextEdit; a retried model step branches from
// before the abandoned reply; anything else (a summary fold, a message
// inserted mid-history) is recorded as a reset — an empty Compaction
// followed by the request's messages. A recorded request is checked
// against the view it produces before it is appended.
//
// One session per thread (SessionID); deep sub-agent threads get their
// own. The log keeps write handles open (MaxOpen, least recently used
// closed first) until Close. A recording failure is noted
// (middleware_note "session_log") and the run continues, unless Strict.
type SessionLog struct {
	// Store holds the sessions.
	Store session.Store
	// Strict fails the model call when recording fails.
	Strict bool
	// MaxOpen bounds the write handles kept open (default 64).
	MaxOpen int

	mu    sync.Mutex
	open  map[string]*loggedSession
	order []string // least recently used first
}

// NewSessionLog returns a SessionLog over st.
func NewSessionLog(st session.Store) *SessionLog { return &SessionLog{Store: st} }

// WithSessionLog records every model request and reply of the agent's
// threads into l (see SessionLog).
func WithSessionLog(l *SessionLog) Option {
	return func(c *config) error {
		if l == nil || l.Store == nil {
			return errors.New("agentkit: WithSessionLog needs a SessionLog with a Store")
		}
		c.sessionLog = l
		return nil
	}
}

var sessionIDRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// SessionID is the session a thread is recorded in: the thread id itself
// when it is a valid session id, else "t-" and a hash of it (the thread
// id is kept in the header's Meta["thread"]).
func (l *SessionLog) SessionID(thread string) string {
	if sessionIDRe.MatchString(thread) {
		return thread
	}
	sum := sha256.Sum256([]byte(thread))
	return "t-" + hex.EncodeToString(sum[:12])
}

// Close closes every open session handle.
func (l *SessionLog) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	var errs []error
	for _, s := range l.open {
		s.mu.Lock()
		errs = append(errs, s.h.Close())
		s.mu.Unlock()
	}
	l.open, l.order = nil, nil
	return errors.Join(errs...)
}

// loggedSession is an open session, the entries written to it (the log
// is its only writer, so the cache stays exact) and a cache of its view.
type loggedSession struct {
	mu      sync.Mutex
	h       session.Handle
	closed  bool // evicted: callers holding it open the session again
	entries []session.Entry
	byID    map[string]int
	c       viewCache
}

// viewCache is the view at leaf, kept up to date by appends so the common
// call — new messages at the end — costs only the new messages.
type viewCache struct {
	ok     bool
	leaf   string
	model  session.ModelChange
	sys    session.SystemState
	prompt string          // sys.Prompt()
	tools  []model.ToolDef // the tools sys was last compared with
	msgs   []schema.Message
	raw    [][]byte        // msgs encoded
	src    []string        // msgs' entry ids
	ids    map[string]bool // msgs' message ids
	// the last recorded request's messages (shallow copies) and their
	// encodings: a message of the next request that is the same value
	// (same id, fields and content array — requests never edit messages
	// in place, the mwtest contract) reuses its encoding
	req    []schema.Message
	reqRaw [][]byte
}

func (l *SessionLog) session(ctx context.Context, thread, agent string) (*loggedSession, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	id := l.SessionID(thread)
	if s, ok := l.open[id]; ok {
		l.order = append(slices.DeleteFunc(l.order, func(x string) bool { return x == id }), id)
		return s, nil
	}
	h, err := l.Store.Open(ctx, id, session.ReadWrite)
	if errors.Is(err, session.ErrNotFound) {
		meta := map[string]string{"thread": thread}
		if agent != "" {
			meta["agent"] = agent
		}
		h, err = l.Store.Create(ctx, session.Header{ID: id, Meta: meta})
	}
	if err != nil {
		return nil, err
	}
	es, err := session.All(ctx, h)
	if err != nil {
		h.Close()
		return nil, err
	}
	s := &loggedSession{h: h, byID: map[string]int{}}
	s.add(es)
	if l.open == nil {
		l.open = map[string]*loggedSession{}
	}
	l.open[id] = s
	l.order = append(l.order, id)
	max := l.MaxOpen
	if max <= 0 {
		max = 64
	}
	for len(l.order) > max {
		old := l.order[0]
		l.order = l.order[1:]
		if o := l.open[old]; o != nil {
			o.mu.Lock()
			o.h.Close()
			o.closed = true
			o.mu.Unlock()
			delete(l.open, old)
		}
	}
	return s, nil
}

func (s *loggedSession) add(es []session.Entry) {
	for _, e := range es {
		s.byID[e.ID] = len(s.entries)
		s.entries = append(s.entries, e)
	}
}

func (s *loggedSession) appendEntries(ctx context.Context, es []session.Entry) ([]session.Entry, error) {
	if len(es) == 0 {
		return nil, nil
	}
	out, err := s.h.Append(ctx, es...)
	if err != nil {
		s.c.ok = false
		return nil, err
	}
	s.add(out)
	return out, nil
}

// rebuild computes the view of the handle's leaf from the entries.
func (s *loggedSession) rebuild() ([]session.Entry, error) {
	leaf := s.h.Leaf()
	path, err := session.Path(s.entries, leaf)
	if err != nil {
		return nil, err
	}
	v, err := session.BuildView(path)
	if err != nil {
		return nil, err
	}
	s.c = viewCache{ok: true, leaf: leaf, model: v.Model, sys: v.System, prompt: v.System.Prompt(), tools: v.System.Tools,
		msgs: v.Messages, raw: encode(v.Messages), src: v.Sources, ids: map[string]bool{}}
	for _, m := range v.Messages {
		s.c.ids[m.ID] = m.ID != ""
	}
	return path, nil
}

// appendable reports whether msgs, appended, show in the view as they
// are: none reuses an id (it would replace a message in place) or merges
// with a tool-result message before it.
func (s *loggedSession) appendable(msgs []schema.Message) bool {
	prev := schema.Message{}
	if n := len(s.c.msgs); n > 0 {
		prev = s.c.msgs[n-1]
	}
	seen := map[string]bool{}
	for _, m := range msgs {
		if m.ID != "" && (s.c.ids[m.ID] || seen[m.ID]) || toolResultsOnly(m) && toolResultsOnly(prev) {
			return false
		}
		seen[m.ID] = true
		prev = m
	}
	return true
}

func toolResultsOnly(m schema.Message) bool {
	return m.Role == schema.RoleUser && len(m.Content) > 0 &&
		!slices.ContainsFunc(m.Content, func(b schema.Block) bool { return b.Type != schema.BlockToolResult })
}

func (c *viewCache) push(m schema.Message, raw []byte, src string) {
	c.msgs = append(c.msgs, m)
	c.raw = append(c.raw, raw)
	c.src = append(c.src, src)
	if m.ID != "" {
		c.ids[m.ID] = true
	}
}

func (s *loggedSession) view() session.View {
	return session.View{System: s.c.sys, Model: s.c.model, Messages: s.c.msgs, Sources: s.c.src}
}

// encodeRequest encodes msgs, reusing the last request's encodings for
// messages that are the same values.
func (s *loggedSession) encodeRequest(msgs []schema.Message) [][]byte {
	out := make([][]byte, len(msgs))
	for i, m := range msgs {
		if i < len(s.c.req) && sameValue(m, s.c.req[i]) {
			out[i] = s.c.reqRaw[i]
			continue
		}
		out[i], _ = json.Marshal(m)
	}
	return out
}

func sameValue(a, b schema.Message) bool {
	return a.ID == b.ID && a.Role == b.Role && a.Model == b.Model && a.StopReason == b.StopReason && a.Usage == b.Usage &&
		a.CreatedAt.Equal(b.CreatedAt) && len(a.Content) == len(b.Content) && (len(a.Content) == 0 || &a.Content[0] == &b.Content[0])
}

// lockSession returns the thread's session locked (reopened when it was
// evicted meanwhile).
func (l *SessionLog) lockSession(ctx context.Context, thread, agent string) (*loggedSession, error) {
	for {
		s, err := l.session(ctx, thread, agent)
		if err != nil {
			return nil, err
		}
		s.mu.Lock()
		if !s.closed {
			return s, nil
		}
		s.mu.Unlock()
	}
}

// wireSettings is the part of a model request a Model entry records.
type wireSettings struct {
	ToolChoice      string                     `json:"tool_choice,omitempty"`
	MaxOutputTokens int                        `json:"max_output_tokens,omitempty"`
	Temperature     *float64                   `json:"temperature,omitempty"`
	TopP            *float64                   `json:"top_p,omitempty"`
	Stop            []string                   `json:"stop,omitempty"`
	Thinking        *model.Thinking            `json:"thinking,omitempty"`
	Options         map[string]json.RawMessage `json:"options,omitempty"`
	ResponseFormat  *model.ResponseFormat      `json:"response_format,omitempty"`
}

func requestModel(m model.Model, req *model.Request) (session.ModelChange, error) {
	info := m.Info()
	name := info.Model
	if info.Provider != "" {
		name = info.Provider + ":" + info.Model
	}
	if name == "" {
		name = "unknown"
	}
	raw, err := json.Marshal(wireSettings{ToolChoice: req.ToolChoice, MaxOutputTokens: req.MaxOutputTokens, Temperature: req.Temperature,
		TopP: req.TopP, Stop: req.Stop, Thinking: req.Thinking, Options: req.Options, ResponseFormat: req.ResponseFormat})
	if err != nil {
		return session.ModelChange{}, err
	}
	mc := session.ModelChange{Model: name}
	if string(raw) != "{}" {
		mc.Settings = raw
	}
	return mc, nil
}

const systemSection = "system"

func requestSystem(req *model.Request) session.SystemState {
	var st session.SystemState
	if req.System != "" {
		st.Sections = []session.Section{{Name: systemSection, Text: req.System}}
	}
	st.Tools = slices.Clone(req.Tools)
	return st
}

// recordRequest appends the entries that make the session's view equal req.
func (l *SessionLog) recordRequest(ctx context.Context, thread, agent string, m model.Model, req *model.Request) error {
	s, err := l.lockSession(ctx, thread, agent)
	if err != nil {
		return err
	}
	defer s.mu.Unlock()
	wantModel, err := requestModel(m, req)
	if err != nil {
		return err
	}
	if !s.c.ok || s.c.leaf != s.h.Leaf() {
		if _, err := s.rebuild(); err != nil {
			return err
		}
	}
	want := s.encodeRequest(req.Messages)
	if p := commonPrefix(s.c.raw, want); p == len(s.c.raw) && s.appendable(req.Messages[p:]) {
		// the common case: the request continues the logged view
		head, sys := s.headEntries(wantModel, req)
		es := slices.Clone(head)
		for _, msg := range req.Messages[p:] {
			e, err := session.Message.New(msg)
			if err != nil {
				return err
			}
			es = append(es, e)
		}
		out, err := s.appendEntries(ctx, es)
		if err != nil {
			return err
		}
		s.c.model, s.c.sys, s.c.prompt, s.c.tools = wantModel, sys, req.System, req.Tools
		for i, e := range out[len(head):] {
			s.c.push(req.Messages[p+i], want[p+i], e.ID)
		}
		s.c.leaf = s.h.Leaf()
		s.c.req, s.c.reqRaw = slices.Clone(req.Messages), want
		return nil
	}
	if err := s.recordDiff(ctx, wantModel, req, want); err != nil {
		return err
	}
	if _, err := s.rebuild(); err != nil {
		return err
	}
	s.c.req, s.c.reqRaw = slices.Clone(req.Messages), want
	return nil
}

// headEntries are the Model and System entries a request needs, and the
// system state it arrives at.
func (s *loggedSession) headEntries(wantModel session.ModelChange, req *model.Request) ([]session.Entry, session.SystemState) {
	var head []session.Entry
	if s.c.model.Model != wantModel.Model || !bytes.Equal(s.c.model.Settings, wantModel.Settings) {
		head = append(head, session.Model.MustNew(wantModel))
	}
	if req.System == s.c.prompt && sameTools(req.Tools, s.c.tools) {
		return head, s.c.sys
	}
	wantSys := requestSystem(req)
	if !sameJSON(s.c.sys, wantSys) {
		head = append(head, session.System.MustNew(systemPatch(s.c.sys, wantSys)))
	}
	return head, wantSys
}

func sameTools(a, b []model.ToolDef) bool {
	return slices.EqualFunc(a, b, func(x, y model.ToolDef) bool {
		return x.Name == y.Name && x.Description == y.Description && bytes.Equal(x.InputSchema, y.InputSchema)
	})
}

// recordDiff records a request that does not continue the view: a retry
// branches, request-only edits become context edits, anything else a
// reset; the result is verified against the request before it is
// appended.
func (s *loggedSession) recordDiff(ctx context.Context, wantModel session.ModelChange, req *model.Request, want [][]byte) error {
	path, err := s.rebuild()
	if err != nil {
		return err
	}
	// a retried model step: the request is a prefix of what was logged
	// (an earlier attempt's reply) — branch from before it
	retried := ""
	if p := commonPrefix(s.c.raw, want); p == len(want) && p < len(s.c.raw) {
		if e := s.entries[s.byID[s.c.src[p]]]; e.Type != session.Compaction.Name() {
			retried = e.ID
			if err := s.h.SetLeaf(e.Parent); err != nil {
				return err
			}
			if path, err = s.rebuild(); err != nil {
				return err
			}
		}
	}
	var head []session.Entry
	if retried != "" {
		// the label makes the branch the session's latest entry, so the
		// leaf survives a reopen and readers follow it
		head = append(head, session.Label.MustNew(session.LabelData{Target: retried, Label: "retried"}))
	}
	h, _ := s.headEntries(wantModel, req)
	head = append(head, h...)
	wantSys := requestSystem(req)
	diff := append(slices.Clone(head), messageDiff(s.view(), s.c.raw, s.entries, s.byID, req.Messages, want)...)
	if !reproduces(path, diff, wantModel, wantSys, want) {
		diff = append(head, resetEntries(req.Messages)...)
		if !reproduces(path, diff, wantModel, wantSys, want) {
			return errors.New("agentkit: session log cannot reproduce the request")
		}
	}
	_, err = s.appendEntries(ctx, diff)
	return err
}

// recordReply appends the messages a model step committed.
func (l *SessionLog) recordReply(ctx context.Context, thread, agent string, msgs []schema.Message) error {
	s, err := l.lockSession(ctx, thread, agent)
	if err != nil {
		return err
	}
	defer s.mu.Unlock()
	cached := s.c.ok && s.c.leaf == s.h.Leaf() && s.appendable(msgs)
	es := make([]session.Entry, 0, len(msgs))
	raws := make([][]byte, 0, len(msgs))
	for _, m := range msgs {
		e, err := session.Message.New(m)
		if err != nil {
			return err
		}
		es = append(es, e)
		raw, _ := json.Marshal(m)
		raws = append(raws, raw)
	}
	out, err := s.appendEntries(ctx, es)
	if err != nil || !cached {
		s.c.ok = false
		return err
	}
	for i, e := range out {
		s.c.push(msgs[i], raws[i], e.ID)
	}
	s.c.leaf = s.h.Leaf()
	return nil
}

// systemPatch turns have into want; a reset when a plain patch would not
// keep want's tool order.
func systemPatch(have, want session.SystemState) session.SystemPatch {
	var p session.SystemPatch
	if hp, wp := have.Prompt(), want.Prompt(); hp != wp {
		sp := session.SectionPatch{Name: systemSection}
		if wp != "" {
			sp.Text = &wp
		}
		p.Sections = append(p.Sections, sp)
	}
	wantTools := map[string]model.ToolDef{}
	for _, t := range want.Tools {
		wantTools[t.Name] = t
	}
	for _, t := range have.Tools {
		if w, ok := wantTools[t.Name]; !ok || !sameJSON(w, t) {
			p.ToolsRemoved = append(p.ToolsRemoved, t.Name)
		}
	}
	haveTools := map[string]model.ToolDef{}
	for _, t := range have.Tools {
		haveTools[t.Name] = t
	}
	for _, t := range want.Tools {
		if h, ok := haveTools[t.Name]; !ok || !sameJSON(h, t) {
			p.ToolsAdded = append(p.ToolsAdded, t)
		}
	}
	if sameJSON(have.Apply(p), want) {
		return p
	}
	reset := session.SystemPatch{Reset: true, ToolsAdded: want.Tools}
	for _, sec := range want.Sections {
		text := sec.Text
		reset.Sections = append(reset.Sections, session.SectionPatch{Name: sec.Name, Text: &text})
	}
	return reset
}

// messageDiff is the entries that turn the view's messages into want:
// appends, and context edits for messages middleware changed or dropped
// from the request; nil when that is not enough (the caller resets).
func messageDiff(v session.View, haveRaw [][]byte, entries []session.Entry, byID map[string]int, want []schema.Message, wantRaw [][]byte) []session.Entry {
	have := v.Messages
	p := commonPrefix(haveRaw, wantRaw)
	key := func(m schema.Message, raw []byte) string {
		if m.ID != "" {
			return "id:" + m.ID
		}
		return "json:" + string(raw)
	}
	var out []session.Entry
	if p < len(have) {
		lastIn := map[string]int{}
		for i, m := range want {
			lastIn[key(m, wantRaw[i])] = i
		}
		editable := func(i int) bool {
			t := entries[byID[v.Sources[i]]].Type
			return t == session.Message.Name() || t == session.Injected.Name() || t == session.BranchSummary.Name()
		}
		i, x := p, p
		for i < len(have) {
			k := key(have[i], haveRaw[i])
			last, inWant := lastIn[k]
			switch {
			case x < len(want) && k == key(want[x], wantRaw[x]):
				if !bytes.Equal(haveRaw[i], wantRaw[x]) {
					edited := have[i]
					edited.Content = want[x].Content
					if !editable(i) || len(want[x].Content) == 0 || !sameJSON(edited, want[x]) {
						return nil
					}
					out = append(out, session.ContextEdit.MustNew(session.ContextEditData{Target: v.Sources[i], Content: want[x].Content}))
				}
				i, x = i+1, x+1
			case !inWant || last < x:
				if !editable(i) {
					return nil
				}
				out = append(out, session.ContextEdit.MustNew(session.ContextEditData{Target: v.Sources[i], Omit: true}))
				i++
			default:
				return nil
			}
		}
		p = x
	}
	for _, m := range want[p:] {
		e, err := session.Message.New(m)
		if err != nil {
			return nil
		}
		out = append(out, e)
	}
	return out
}

// resetEntries hide the branch's history and restate want.
func resetEntries(want []schema.Message) []session.Entry {
	out := []session.Entry{session.Compaction.MustNew(session.CompactionData{})}
	for _, m := range want {
		if e, err := session.Message.New(m); err == nil {
			out = append(out, e)
		}
	}
	return out
}

// reproduces reports whether path followed by es yields the request.
func reproduces(path, es []session.Entry, wantModel session.ModelChange, wantSys session.SystemState, want [][]byte) bool {
	cand := slices.Concat(path, es)
	v, err := session.BuildView(cand)
	if err != nil || v.Model.Model != wantModel.Model || !bytes.Equal(v.Model.Settings, wantModel.Settings) {
		return false
	}
	if v.System.Prompt() != wantSys.Prompt() || !sameJSON(v.System.Tools, wantSys.Tools) {
		return false
	}
	got := encode(v.Messages)
	return len(got) == len(want) && commonPrefix(got, want) == len(want)
}

// encode is the JSON of each message (nil for one that does not encode,
// which then never compares equal).
func encode(ms []schema.Message) [][]byte {
	out := make([][]byte, len(ms))
	for i, m := range ms {
		out[i], _ = json.Marshal(m)
	}
	return out
}

func commonPrefix(a, b [][]byte) int {
	n := 0
	for n < len(a) && n < len(b) && a[n] != nil && (sameSlice(a[n], b[n]) || bytes.Equal(a[n], b[n])) {
		n++
	}
	return n
}

func sameSlice(a, b []byte) bool { return len(a) == len(b) && len(a) > 0 && &a[0] == &b[0] }

func sameJSON(a, b any) bool {
	x, err1 := json.Marshal(a)
	y, err2 := json.Marshal(b)
	return err1 == nil && err2 == nil && bytes.Equal(x, y)
}

// logRequest records a model request when the agent has a session log.
func (a *Agent) logRequest(ctx context.Context, r *ModelRequest, req *model.Request) error {
	l := a.cfg.sessionLog
	if l == nil {
		return nil
	}
	return a.sessionLogResult(ctx, l.recordRequest(context.WithoutCancel(ctx), sessionThread(ctx, r.Runtime), a.cfg.name, r.Model, req))
}

// logReply records a model step's committed messages.
func (a *Agent) logReply(ctx context.Context, thread string, msgs []schema.Message) error {
	l := a.cfg.sessionLog
	if l == nil {
		return nil
	}
	return a.sessionLogResult(ctx, l.recordReply(context.WithoutCancel(ctx), thread, a.cfg.name, msgs))
}

func (a *Agent) sessionLogResult(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if a.cfg.sessionLog.Strict {
		return fmt.Errorf("agentkit: session log: %w", err)
	}
	EmitNote(ctx, Note{Middleware: "session_log", Note: "recording failed: " + err.Error()})
	return nil
}

func sessionThread(ctx context.Context, rt *Runtime) string {
	if rt != nil && rt.Thread != "" {
		return rt.Thread
	}
	if ti, ok := kernel.Info(ctx); ok {
		return ti.ThreadID
	}
	return "default"
}
