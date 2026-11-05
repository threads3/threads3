package memory

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

func TestAgentKindAndCJKSearch(t *testing.T) {
	if k := AgentKind("helper"); k != "agent:helper" || !IsAgentKind(k) {
		t.Fatalf("short: %q", k)
	}
	long := AgentKind(strings.Repeat("客服助手", 10) + "-very-long-agent-name")
	if !IsAgentKind(long) || len(long) > 32 || long != AgentKind(strings.Repeat("客服助手", 10)+"-very-long-agent-name") {
		t.Fatalf("long: %q", long)
	}
	if Validate(Entry{Kind: "agent:x", Content: "c"}) != nil || Validate(Entry{Kind: "agent:", Content: "c"}) == nil || Validate(Entry{Kind: "team", Content: "c"}) == nil {
		t.Fatal("validate kinds")
	}
	es := []Entry{{ID: "1", Content: "用户偏好使用深色主题"}, {ID: "2", Content: "deploys on Fridays are forbidden"}}
	if got := Search(es, "深色主题", 5); len(got) != 1 || got[0].ID != "1" {
		t.Fatalf("cjk search: %+v", got)
	}
	if got := Search(es, "fridays", 5); len(got) != 1 || got[0].ID != "2" {
		t.Fatalf("latin search: %+v", got)
	}
}

// Semantic search finds an entry sharing no words with the query, and
// falls back to keywords when embedding fails.
func TestSemanticSearch(t *testing.T) {
	st := NewFileStore(t.TempDir()+"/m.json", KindUser)
	ctx := context.Background()
	for _, c := range []string{"prefers dark color themes", "deploys happen on Tuesdays"} {
		if _, err := st.Add(ctx, Entry{Kind: KindUser, Content: c}); err != nil {
			t.Fatal(err)
		}
	}
	// toy embedding: dimension 0 = "visual/appearance", 1 = "release/schedule"
	concept := func(s string) []float32 {
		v := []float32{0.01, 0.01}
		for _, w := range []string{"dark", "theme", "night mode", "appearance"} {
			if strings.Contains(s, w) {
				v[0]++
			}
		}
		for _, w := range []string{"deploy", "release", "ship"} {
			if strings.Contains(s, w) {
				v[1]++
			}
		}
		return v
	}
	calls := 0
	sem := &Semantic{Store: st, Embed: func(_ context.Context, ts []string) ([][]float32, error) {
		calls++
		out := make([][]float32, len(ts))
		for i, s := range ts {
			out[i] = concept(s)
		}
		return out, nil
	}}
	got, err := sem.Search(ctx, "night mode appearance", 1)
	if err != nil || len(got) != 1 || !strings.Contains(got[0].Content, "dark") {
		t.Fatalf("semantic: %+v %v", got, err)
	}
	sem.Search(ctx, "when do we ship", 1)
	if calls != 2 {
		t.Fatalf("entry vectors are cached: %d embed calls", calls)
	}
	failing := &Semantic{Store: st, Embed: func(context.Context, []string) ([][]float32, error) { return nil, errors.New("down") }}
	if got, err := failing.Search(ctx, "tuesdays", 5); err != nil || len(got) != 1 {
		t.Fatalf("fallback: %+v %v", got, err)
	}
}

// Design 22 F6: organization rules come from their own store and list
// with the rest.
func TestOrgMemory(t *testing.T) {
	ctx := context.Background()
	org := NewFileStore(filepath.Join(t.TempDir(), "org.json"), KindOrg)
	if _, err := org.Add(ctx, Entry{Kind: KindOrg, Content: "所有回复使用简体中文"}); err != nil {
		t.Fatal(err)
	}
	r := &Router{Project: NewFileStore(filepath.Join(t.TempDir(), "p.json"), KindProject), Org: org}
	all, err := r.List(ctx, "")
	if err != nil || len(all) != 1 || all[0].Kind != KindOrg {
		t.Fatalf("list: %+v %v", all, err)
	}
	if got, _ := r.List(ctx, KindOrg); len(got) != 1 {
		t.Fatalf("org list: %+v", got)
	}
}
