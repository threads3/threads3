package middleware_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/memory"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/skills"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

type capEnv struct {
	e  *runtime.Engine
	fm *fake.Model
}

func newCapEnv(t *testing.T, cfg runtime.Config, steps ...fake.Step) capEnv {
	t.Helper()
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	fm := fake.New(fake.Config{Steps: steps})
	cfg.Store, cfg.Models, cfg.DefaultModel, cfg.Workdir = st, map[string]model.Model{"fake": fm}, "fake", t.TempDir()
	if cfg.Tools == nil {
		cfg.Tools = tool.NewRegistry()
	}
	cfg.Retry = model.RetryConfig{MaxAttempts: 1}
	e, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	return capEnv{e, fm}
}

func (v capEnv) run(t *testing.T, task string, tools ...string) runtime.RunView {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ref, err := v.e.Submit(ctx, runtime.SubmitRequest{TaskID: task, Definition: agent.Definition{Name: "a", Model: "fake", Tools: tools,
		Policy: policy.Config{Mode: policy.ModeFullAuto}}, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	rv, err := v.e.WaitTerminal(ctx, ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	return rv
}

func skillCatalog(t *testing.T) *skills.Catalog {
	t.Helper()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "deploy"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "deploy", "SKILL.md"), []byte("---\nname: deploy\ndescription: ship it\n---\n# Deploy\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return skills.Load(root)
}

func offered(req *model.Request, name string) bool {
	for _, d := range req.Tools {
		if d.Name == name {
			return true
		}
	}
	return false
}

func TestSkillsCapabilityIsMiddlewareAndRemovable(t *testing.T) {
	cat := skillCatalog(t)
	on := newCapEnv(t, runtime.Config{Skills: cat}, text("hi"))
	rv := on.run(t, "", "skill")
	req := on.fm.Requests()[0]
	if !offered(req, "skill") || !strings.Contains(req.System, "## Skills") || !strings.Contains(req.System, "deploy — ship it") {
		t.Fatalf("skills capability missing: tools=%v system=%q", req.Tools, req.System)
	}
	evs, _ := on.e.ReadEvents(context.Background(), rv.Record.ID, 0, 200)
	var chain string
	for _, ev := range evs {
		if ev.Type == schema.EventMiddlewareChain {
			chain = string(ev.Data)
		}
	}
	if !strings.Contains(chain, `"name":"skills"`) {
		t.Fatalf("the kernel capability must show in the chain: %s", chain)
	}

	off := newCapEnv(t, runtime.Config{Skills: cat, Middleware: []runtime.Middleware{runtime.Without(runtime.CapSkills)}},
		toolUse("c1", "skill", `{"name":"deploy"}`), text("done"))
	rv = off.run(t, "", "skill")
	req = off.fm.Requests()[0]
	if offered(req, "skill") || strings.Contains(req.System, "## Skills") {
		t.Fatalf("Without(skills) left the capability: tools=%v system=%q", req.Tools, req.System)
	}
	if len(rv.Calls) != 1 || rv.Calls[0].Status != store.CallDenied {
		t.Fatalf("a removed capability's tool must not be callable: %+v", rv.Calls)
	}
}

type memStore struct{ entries []memory.Entry }

func (m *memStore) Add(ctx context.Context, e memory.Entry) (memory.Entry, error) {
	e.ID = "m" + string(rune('0'+len(m.entries)))
	m.entries = append(m.entries, e)
	return e, nil
}
func (m *memStore) List(ctx context.Context, kind string) ([]memory.Entry, error) {
	var out []memory.Entry
	for _, e := range m.entries {
		if kind == "" || e.Kind == kind {
			out = append(out, e)
		}
	}
	return out, nil
}
func (m *memStore) Delete(ctx context.Context, id string) error { return nil }
func (m *memStore) Search(ctx context.Context, q string, limit int) ([]memory.Entry, error) {
	return m.List(ctx, "")
}

func firstUserText(rv runtime.RunView) string {
	var b strings.Builder
	for _, bl := range rv.Messages[0].Message.Content {
		b.WriteString(bl.Text)
	}
	return b.String()
}

func TestMemoryCapabilityReplacedByNameAndCustomSeed(t *testing.T) {
	own := &memStore{entries: []memory.Entry{{Kind: memory.KindUser, Content: "prefers tabs"}}}
	seed := &runtime.FuncMiddleware{ID: "ticket"}
	v := newCapEnv(t, runtime.Config{Middleware: []runtime.Middleware{runtime.MemoryCapability{Store: own}, seeder{seed}}},
		toolUse("c1", "memory_write", `{"content":"uses go 1.25","kind":"project"}`), text("saved"), text("again"))
	rv := v.run(t, "", "memory_write", "memory_search", "memory_delete")
	first := firstUserText(rv)
	if !strings.Contains(first, "prefers tabs") || !strings.Contains(first, "<ticket>T-42</ticket>") {
		t.Fatalf("seeds missing from the first message: %q", first)
	}
	if len(own.entries) != 2 || rv.Calls[0].Status != store.CallSucceeded {
		t.Fatalf("the replacement capability's tool must run: entries=%v calls=%+v", own.entries, rv.Calls)
	}
	// seeds are a first-run snapshot: the next run of the task carries the
	// first message over instead of seeding again
	rv2 := v.run(t, rv.Record.TaskID, "memory_write", "memory_search", "memory_delete")
	n := 0
	for _, m := range rv2.Messages {
		for _, bl := range m.Message.Content {
			n += strings.Count(bl.Text, "<ticket>")
		}
	}
	if n != 1 {
		t.Fatalf("seeded %d times across the task", n)
	}
}

type seeder struct{ *runtime.FuncMiddleware }

func (seeder) SeedContext(ctx context.Context, def agent.Definition) ([]schema.Block, error) {
	return []schema.Block{{Type: schema.BlockText, Text: "<ticket>T-42</ticket>"}}, nil
}
