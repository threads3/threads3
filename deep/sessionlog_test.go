package deep_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/session"
)

// reproducedModel checks that some session of st reproduces every request
// exactly (the main agent's and the sub-agent's threads each have one).
type reproducedModel struct {
	model.Model
	t     *testing.T
	st    session.Store
	mu    sync.Mutex
	calls int
}

func (m *reproducedModel) Stream(ctx context.Context, req *model.Request) (model.Stream, error) {
	m.mu.Lock()
	m.calls++
	m.mu.Unlock()
	want, _ := json.Marshal(req.Messages)
	infos, err := m.st.List(ctx)
	if err != nil {
		m.t.Error(err)
	}
	found := false
	for _, info := range infos {
		r, err := m.st.Open(ctx, info.Header.ID, session.ReadOnly)
		if err != nil {
			m.t.Error(err)
			continue
		}
		v, err := session.Load(ctx, r)
		r.Close()
		got, _ := json.Marshal(v.Messages)
		if err == nil && string(got) == string(want) && v.System.Prompt() == req.System {
			found = true
			break
		}
	}
	if !found {
		m.t.Errorf("no session reproduces request %s", want)
	}
	return m.Model.Stream(ctx, req)
}

func TestSessionLogRecordsTheDeepStack(t *testing.T) {
	ctx := context.Background()
	st := session.NewMemory()
	log := agentkit.NewSessionLog(st)
	defer log.Close()
	reviewer := &reproducedModel{t: t, st: st, Model: fake.Script(fake.Reply("The changelog misses the breaking change."))}
	main := &reproducedModel{t: t, st: st, Model: fake.Script(
		fake.Call("todo_write", map[string]any{"todos": []map[string]string{{"content": "review", "status": "in_progress"}}}),
		fake.Call("write_file", map[string]any{"file_path": "/notes.md", "content": "release notes"}),
		fake.Call("task", map[string]any{"description": "Review CHANGELOG.md", "subagent_type": "reviewer"}),
		fake.Reply("Review done."),
	)}
	a, err := deep.New(main, deep.InMemory(), deep.WithoutGeneralPurpose(), deep.WithSessionLog(log),
		deep.WithSubAgents(deep.SubAgent{Name: "reviewer", Description: "Reviews changelogs", SystemPrompt: "Be strict.", Model: reviewer}))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if _, err := a.Chat(ctx, "release", "Review the release"); err != nil {
		t.Fatal(err)
	}
	if main.calls != 4 || reviewer.calls != 1 {
		t.Fatalf("calls: main %d, reviewer %d", main.calls, reviewer.calls)
	}
	infos, _ := st.List(ctx)
	if len(infos) != 2 {
		t.Fatalf("%d sessions, want the main thread's and the sub-agent's", len(infos))
	}
	threads := map[string]bool{}
	for _, info := range infos {
		threads[info.Header.Meta["thread"]] = true
	}
	if !threads["release"] {
		t.Fatalf("sessions %v", threads)
	}
}
