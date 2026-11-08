package deep_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/memory"
)

// memStore is an in-memory memory.Store.
type memStore struct {
	mu sync.Mutex
	es []memory.Entry
}

func (s *memStore) Add(_ context.Context, e memory.Entry) (memory.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e.ID = fmt.Sprint("m", len(s.es)+1)
	s.es = append(s.es, e)
	return e, nil
}

func (s *memStore) List(_ context.Context, kind string) ([]memory.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []memory.Entry
	for _, e := range s.es {
		if kind == "" || e.Kind == kind {
			out = append(out, e)
		}
	}
	return out, nil
}

func (s *memStore) Delete(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, e := range s.es {
		if e.ID == id {
			s.es = append(s.es[:i], s.es[i+1:]...)
			return nil
		}
	}
	return fmt.Errorf("not found")
}

func (s *memStore) Search(ctx context.Context, q string, limit int) ([]memory.Entry, error) {
	all, _ := s.List(ctx, "")
	return memory.Search(all, q, limit), nil
}

type userCtx struct{ user string }

func TestLongTermMemoryScopes(t *testing.T) {
	st := &memStore{}
	_, _ = st.Add(context.Background(), memory.Entry{Kind: memory.KindOrg, Content: "Never promise refunds."})
	mw := deep.LongTermMemory(deep.LongTermMemoryConfig{Store: st, User: func(ctx context.Context) string {
		u, _ := agentkit.ContextAs[userCtx](ctx)
		return u.user
	}})
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("w1", "memory_write", `{"content":"Alice prefers tea","scope":"user"}`),
		call("w2", "memory_write", `{"content":"The office opens at 9","scope":"agent"}`),
		text("saved"),
		text("hello bob"),
	}})
	a, err := deep.New(m, deep.InMemory(), deep.WithName("concierge"), deep.WithoutGeneralPurpose(), deep.WithMiddleware(mw))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := a.Invoke(ctx, "alice-1", agentkit.Prompt("remember"), agentkit.WithContext(userCtx{"alice"})); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "bob-1", agentkit.Prompt("hi"), agentkit.WithContext(userCtx{"bob"})); err != nil {
		t.Fatal(err)
	}
	reqs := m.Requests()
	bob := reqs[len(reqs)-1].System
	if !strings.Contains(bob, "Never promise refunds") || !strings.Contains(bob, "office opens at 9") || strings.Contains(bob, "Alice prefers tea") {
		t.Fatalf("bob's memories: %s", bob)
	}
	if !strings.Contains(reqs[0].System, "[org] Never promise refunds") {
		t.Fatalf("org memory missing: %s", reqs[0].System)
	}
}
