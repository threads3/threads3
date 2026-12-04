package agentkit_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/integrations/model/fake"
	threadlog "github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

// checkingModel asserts, at every call, that the session log already
// reproduces the request the model receives.
type checkingModel struct {
	model.Model
	t      *testing.T
	st     threadlog.Store
	id     string
	mu     sync.Mutex
	checks int
}

func (m *checkingModel) Stream(ctx context.Context, req *model.Request) (model.Stream, error) {
	m.mu.Lock()
	m.checks++
	m.mu.Unlock()
	r, err := m.st.Open(ctx, m.id, threadlog.ReadOnly)
	if err != nil {
		m.t.Errorf("open session: %v", err)
		return m.Model.Stream(ctx, req)
	}
	defer r.Close()
	v, err := threadlog.Load(ctx, r)
	if err != nil {
		m.t.Errorf("load session: %v", err)
	}
	got, _ := json.Marshal(v.Messages)
	want, _ := json.Marshal(req.Messages)
	tools, _ := json.Marshal(v.System.Tools)
	wantTools, _ := json.Marshal(req.Tools)
	if string(got) != string(want) || v.System.Prompt() != req.System || string(tools) != string(wantTools) {
		m.t.Errorf("call %d: the session does not reproduce the request\nsession %s\nrequest %s", m.checks, got, want)
	}
	return m.Model.Stream(ctx, req)
}

type echoIn struct {
	Text string `json:"text"`
}

func TestSessionLogReproducesEveryRequest(t *testing.T) {
	ctx := context.Background()
	st := threadlog.NewMemory()
	log := agentkit.NewSessionLog(st)
	defer log.Close()
	m := &checkingModel{t: t, st: st, id: agentkit.SessionID("t1"), Model: fake.Script(
		fake.Call("echo", map[string]string{"text": "a long tool output"}),
		fake.Reply("done"),
		fake.Reply("second answer"),
	)}
	echo := tool.ReadOnly("echo", "Echo text", func(_ context.Context, in echoIn) (string, error) { return in.Text, nil })
	// request-only edit: tool results older than the last message are
	// cleared in the request (the thread keeps the original)
	clear := agentkit.WrapModelCall("clear", func(ctx context.Context, req *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
		cp := *req
		cp.Messages = nil
		for i, msg := range req.Messages {
			if i < len(req.Messages)-1 && len(msg.Content) > 0 && msg.Content[0].Type == schema.BlockToolResult {
				c := msg
				c.Content = []schema.Block{{Type: schema.BlockToolResult, ToolCallID: msg.Content[0].ToolCallID,
					Content: []schema.Block{{Type: schema.BlockText, Text: "[cleared]"}}}}
				msg = c
			}
			cp.Messages = append(cp.Messages, msg)
		}
		return next(ctx, &cp)
	})
	a, err := agentkit.New(m, agentkit.WithSystemPrompt("You are terse."), agentkit.WithTools(echo),
		agentkit.WithMiddleware(clear), agentkit.WithSessionLog(log))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t1", agentkit.Prompt("use the tool")); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t1", agentkit.Prompt("again")); err != nil {
		t.Fatal(err)
	}
	if m.checks != 3 {
		t.Fatalf("%d model calls", m.checks)
	}

	// the log ends with the last committed reply, and the edit is an entry
	r, err := st.Open(ctx, "t1", threadlog.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	v, err := threadlog.Load(ctx, r)
	if err != nil {
		t.Fatal(err)
	}
	last := v.Messages[len(v.Messages)-1]
	if last.Role != schema.RoleAssistant || agentkit.TextOf(last) != "second answer" {
		t.Fatalf("last logged message %+v", last)
	}
	es, _ := threadlog.All(ctx, r)
	var types []string
	for _, e := range es {
		types = append(types, e.Type)
	}
	if got := strings.Join(types, " "); !strings.Contains(got, "context_edit") || strings.Contains(got, "compaction") {
		t.Fatalf("entries: %s", got)
	}
	if h := r.Header(); h.Meta["thread"] != "t1" {
		t.Fatalf("header %+v", h)
	}
}

func TestSessionLogFailures(t *testing.T) {
	ctx := context.Background()
	st := threadlog.NewMemory()
	// another writer owns the thread's session
	h, err := st.Create(ctx, threadlog.Header{ID: "t1"})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()

	var notes []string
	var mu sync.Mutex
	lax := agentkit.NewSessionLog(st)
	a, _ := agentkit.New(fake.Script(fake.Reply("ok")), agentkit.WithSessionLog(lax),
		agentkit.WithObserver(func(_ context.Context, v any) {
			if n, ok := v.(agentkit.NoteEvent); ok {
				mu.Lock()
				notes = append(notes, n.Note.Middleware+": "+n.Note.Note)
				mu.Unlock()
			}
		}))
	if _, err := a.Invoke(ctx, "t1", agentkit.Prompt("hi")); err != nil {
		t.Fatalf("a lax log failed the run: %v", err)
	}
	if len(notes) == 0 || !strings.HasPrefix(notes[0], "session_log: recording failed") {
		t.Fatalf("notes %q", notes)
	}

	strict := agentkit.NewSessionLog(st)
	strict.Strict = true
	b, _ := agentkit.New(fake.Script(fake.Reply("ok")), agentkit.WithSessionLog(strict))
	if _, err := b.Invoke(ctx, "t1", agentkit.Prompt("hi")); err == nil || !strings.Contains(err.Error(), "session log") {
		t.Fatalf("a strict log did not fail the run: %v", err)
	}
	if _, err := agentkit.New(fake.Script(), agentkit.WithSessionLog(nil)); err == nil {
		t.Fatal("WithSessionLog(nil) accepted")
	}
}
