package memory

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/agent/contextplan"
	"github.com/threads3/threads3/agent/mwtest"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/kv"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/model/catalog"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

func TestUnifiedScopeRecallAndForget(t *testing.T) {
	m := &Unified{Store: kv.NewMemory(nil)}
	ctx := context.Background()
	root, err := m.Remember(ctx, "user likes tea", RememberScope("/user/1"), RememberImportance(.9))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Remember(ctx, "project uses postgres", RememberScope("/user/1/project/x")); err != nil {
		t.Fatal(err)
	}
	hits, err := m.Recall(ctx, "tea", RecallScope("/user/1/project/x"))
	if err != nil || len(hits) != 1 || hits[0].ID != root.ID {
		t.Fatalf("%+v %v", hits, err)
	}
	hits, err = m.Recall(ctx, "postgres", RecallScope("/user/2"))
	if err != nil || len(hits) != 0 {
		t.Fatalf("scope leak %+v %v", hits, err)
	}
	if err := m.Forget(ctx, root.ID); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := m.Find(ctx, root.ID); err != nil || ok {
		t.Fatal("not forgotten")
	}
}

func TestUnifiedRecallScoreAndUse(t *testing.T) {
	m := &Unified{Store: kv.NewMemory(nil)}
	ctx := context.Background()
	low, _ := m.Remember(ctx, "alpha fact", RememberScope("/"), RememberImportance(.1), WithoutInference())
	high, _ := m.Remember(ctx, "alpha fact important", RememberScope("/"), RememberImportance(1), WithoutInference())
	hits, err := m.Recall(ctx, "", RecallScope("/"), RecallLimit(2), WithoutUseUpdate())
	if err != nil || len(hits) != 2 || hits[0].ID != high.ID || hits[1].ID != low.ID {
		t.Fatalf("%+v %v", hits, err)
	}
	if _, err := m.Recall(ctx, "alpha", RecallLimit(1)); err != nil {
		t.Fatal(err)
	}
	got, ok, err := m.Find(ctx, high.ID)
	if err != nil || !ok || got.UseCount == 0 || got.LastUsed.Before(time.Now().Add(-time.Minute)) {
		t.Fatalf("%+v", got)
	}
}

func TestUnifiedOrganize(t *testing.T) {
	m := &Unified{Store: kv.NewMemory(nil)}
	ctx := context.Background()
	a, _ := m.Remember(ctx, "same fact", RememberScope("/s"))
	_, _ = m.Remember(ctx, "same fact", RememberScope("/s"))
	c, _ := m.Remember(ctx, "user likes tea", RememberScope("/s"))
	d, _ := m.Remember(ctx, "user does not like tea", RememberScope("/s"))
	m.Infer = fake.New(fake.Config{Steps: []fake.Step{{Message: &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: `["` + c.ID + `","` + d.ID + `"]`}}}}}})
	r, err := m.Organize(ctx, "/s")
	if err != nil || r.Merged != 1 || r.Conflicts == 0 {
		t.Fatalf("%+v %v", r, err)
	}
	if _, ok, _ := m.Find(ctx, a.ID); ok {
		t.Fatal("duplicate survived")
	}
	for _, id := range []string{c.ID, d.ID} {
		it, ok, _ := m.Find(ctx, id)
		if !ok || !it.Conflict {
			t.Fatalf("not marked %+v", it)
		}
	}
}

func TestOrganizeMergeKeepsRecentUse(t *testing.T) {
	now := time.Now()
	m := &Unified{Store: kv.NewMemory(nil), Now: func() time.Time { return now }, ForgetAfter: time.Hour, MinImportance: .2, MinUseCount: 100}
	ctx := context.Background()
	oldItem, err := m.Remember(ctx, "same fact", RememberScope("/s"), RememberImportance(.1), WithoutInference())
	if err != nil {
		t.Fatal(err)
	}
	fresh, err := m.Remember(ctx, "same fact", RememberScope("/s"), RememberImportance(.1), WithoutInference())
	if err != nil {
		t.Fatal(err)
	}
	oldItem.LastUsed = now.Add(-2 * time.Hour)
	oldItem.UseCount = 50
	ns, _ := namespace(oldItem.Scope)
	if err := putMemory(ctx, m.Store, ns, oldItem); err != nil {
		t.Fatal(err)
	}
	r, err := m.Organize(ctx, "/s")
	if err != nil || r.Merged != 1 || r.Forgotten != 0 {
		t.Fatalf("%+v %v", r, err)
	}
	kept, ok, err := m.Find(ctx, oldItem.ID)
	if err != nil || !ok {
		t.Fatalf("merged memory missing: %+v %v", kept, err)
	}
	if kept.UseCount != 50 || kept.LastUsed.Before(now.Add(-time.Minute)) {
		t.Fatalf("merge lost freshness/use: %+v", kept)
	}
	if _, ok, _ := m.Find(ctx, fresh.ID); ok {
		t.Fatal("duplicate survived")
	}
}

type deletingModel struct {
	*fake.Model
	memory *Unified
	id     string
	once   sync.Once
}

func (m *deletingModel) Stream(ctx context.Context, req *model.Request) (model.Stream, error) {
	m.once.Do(func() { _ = m.memory.Forget(ctx, m.id) })
	return m.Model.Stream(ctx, req)
}

func TestOrganizeDoesNotRestoreForgottenMemory(t *testing.T) {
	ctx := context.Background()
	m := &Unified{Store: kv.NewMemory(nil)}
	target, err := m.Remember(ctx, "user likes tea", RememberScope("/s"), WithoutInference())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Remember(ctx, "project uses postgres", RememberScope("/s"), WithoutInference()); err != nil {
		t.Fatal(err)
	}
	fm := fake.New(fake.Config{Steps: []fake.Step{assistantText(`["` + target.ID + `"]`)}})
	m.Infer = &deletingModel{Model: fm, memory: m, id: target.ID}
	if _, err := m.Organize(ctx, "/s"); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := m.Find(ctx, target.ID); err != nil || ok {
		t.Fatalf("forgotten memory restored: ok=%v err=%v", ok, err)
	}
}

func TestMemoryToolsAndInject(t *testing.T) {
	m := &Unified{Store: kv.NewMemory(nil)}
	tools := Tools(m, ToolDefaultScope("/user/1"))
	if len(tools) != 3 {
		t.Fatal(len(tools))
	}
	if Inject(m, InjectPolicy{Scope: "/user/1"}) == nil {
		t.Fatal("nil middleware")
	}
}

type recordingSkills struct{ docs []SkillDocument }

func (w *recordingSkills) WriteSkill(_ context.Context, sk SkillDocument) error {
	w.docs = append(w.docs, sk)
	return nil
}

func assistantText(text string) fake.Step {
	return fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: text}}}}
}

func TestRememberInferenceExplicitOverrideAndRules(t *testing.T) {
	ctx := context.Background()
	fm := fake.New(fake.Config{Steps: []fake.Step{
		assistantText(`{"kind":"episode","categories":["ops"],"importance":0.9}`),
		assistantText(`{"kind":"fact","categories":["model"],"importance":0.8}`),
	}})
	m := &Unified{Store: kv.NewMemory(nil), Infer: fm}
	it, err := m.Remember(ctx, "deploy finished yesterday", RememberScope("/s"))
	if err != nil || it.Kind != MemoryEpisode || it.Importance != .9 || len(it.Categories) != 1 {
		t.Fatalf("%+v %v", it, err)
	}
	it, err = m.Remember(ctx, "user prefers concise answers", RememberKind(MemoryPreference), RememberCategories("style"))
	if err != nil || it.Kind != MemoryPreference || it.Categories[0] != "style" || it.Importance != .8 {
		t.Fatalf("explicit override lost: %+v %v", it, err)
	}

	plain := &Unified{Store: kv.NewMemory(nil)}
	it, err = plain.Remember(ctx, "I prefer concise answers")
	if err != nil || it.Kind != MemoryPreference || it.Importance <= .5 {
		t.Fatalf("rule inference: %+v %v", it, err)
	}
}

func TestUnifiedExtract(t *testing.T) {
	ctx := context.Background()
	m := &Unified{Store: kv.NewMemory(nil), Infer: fake.New(fake.Config{Steps: []fake.Step{
		assistantText(`[{"content":"user likes tea","kind":"preference","categories":["drink"],"importance":0.7}]`),
	}})}
	items, err := m.Extract(ctx, []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "I like tea"}}}})
	if err != nil || len(items) != 1 || items[0].Kind != MemoryPreference || items[0].Importance != .7 {
		t.Fatalf("%+v %v", items, err)
	}
}

func TestUnifiedRecallDepth(t *testing.T) {
	ctx := context.Background()
	m := &Unified{Store: kv.NewMemory(nil)}
	source := Ref{Thread: "t", Entry: "e"}
	first, _ := m.Remember(ctx, "start database migration", RememberCategories("db"), RememberSource(source), WithoutInference())
	second, _ := m.Remember(ctx, "database backup completed", RememberCategories("db"), WithoutInference())
	third, _ := m.Remember(ctx, "backup restore verified", RememberSource(source), WithoutInference())
	hits, err := m.Recall(ctx, "start", RecallDepth(2), RecallLimit(10), WithoutUseUpdate())
	if err != nil {
		t.Fatal(err)
	}
	ids := map[string]bool{}
	for _, it := range hits {
		ids[it.ID] = true
	}
	if !ids[first.ID] || !ids[second.ID] || !ids[third.ID] {
		t.Fatalf("depth expansion missing: %+v", hits)
	}
}

func TestUnifiedOrganizeForgetAndSkill(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	m := &Unified{Store: kv.NewMemory(nil), Now: func() time.Time { return now }}
	old, err := m.Remember(ctx, "temporary obsolete fact", RememberImportance(.1), WithoutInference())
	if err != nil {
		t.Fatal(err)
	}
	p1, _ := m.Remember(ctx, "how to deploy: first backup then deploy", RememberKind(MemoryProcedure), RememberImportance(.8))
	p2, _ := m.Remember(ctx, "deploy succeeded: first backup then deploy", RememberKind(MemoryEpisode), RememberImportance(.8))
	now = now.Add(181 * 24 * time.Hour)
	skills := &recordingSkills{}
	m.Skills = skills
	m.Infer = fake.New(fake.Config{Steps: []fake.Step{
		assistantText(`[]`),
		assistantText(`{"name":"safe-deploy","description":"Deploy after backup","instructions":"First backup the service, then deploy it.","sources":["` + p1.ID + `","` + p2.ID + `"]}`),
		assistantText(`[]`),
	}})
	r, err := m.Organize(ctx, "/")
	if err != nil || r.Forgotten != 1 || r.Skills != 1 || len(skills.docs) != 1 {
		t.Fatalf("%+v %+v %v", r, skills.docs, err)
	}
	if _, ok, _ := m.Find(ctx, old.ID); ok {
		t.Fatal("stale memory survived")
	}
	r2, err := m.Organize(ctx, "/")
	if err != nil || r2.Skills != 0 || len(skills.docs) != 1 {
		t.Fatalf("skill distilled twice: %+v %+v %v", r2, skills.docs, err)
	}
}

func TestOrganizeWorkflowMemoizes(t *testing.T) {
	ctx := context.Background()
	m := &Unified{Store: kv.NewMemory(nil)}
	st := log.NewMemory()
	first, err := durable.Run(ctx, st, "memory-maintenance", OrganizeWorkflow(m, "/"))
	if err != nil || first.Status != durable.StatusDone {
		t.Fatalf("%+v %v", first, err)
	}
	second, err := durable.Run(ctx, st, "memory-maintenance", OrganizeWorkflow(m, "/"))
	if err != nil || second.Status != durable.StatusDone {
		t.Fatalf("%+v %v", second, err)
	}
	if first.Out != second.Out {
		t.Fatalf("replay changed output: %+v %+v", first.Out, second.Out)
	}
}

type scopePolicy map[string]bool

func (p scopePolicy) CanRead(scope string) bool  { return p["r:"+scope] }
func (p scopePolicy) CanWrite(scope string) bool { return p["w:"+scope] }

func TestMemoryToolsPermissionAndBehavior(t *testing.T) {
	ctx := context.Background()
	m := &Unified{Store: kv.NewMemory(nil)}
	policy := scopePolicy{"w:/user/1": true, "r:/user/1": true}
	tools := Tools(m, ToolDefaultScope("/user/1"), ToolAccess(StaticScopeAccess(policy)))
	byName := map[string]tool.Tool{}
	for _, tt := range tools {
		byName[tt.Spec().Name] = tt
	}
	res, err := byName["memory_remember"].Execute(ctx, tool.Call{Input: json.RawMessage(`{"content":"user likes tea"}`)})
	if err != nil || res.IsError {
		t.Fatalf("%+v %v", res, err)
	}
	res, err = byName["memory_recall"].Execute(ctx, tool.Call{Input: json.RawMessage(`{"query":"tea"}`)})
	if err != nil || res.IsError || !strings.Contains(schema.Text(res.Content), "user likes tea") {
		t.Fatalf("%+v %v", res, err)
	}
	used, _ := m.Recall(ctx, "tea", RecallScope("/user/1"), WithoutUseUpdate())
	if len(used) != 1 || used[0].UseCount != 1 {
		t.Fatalf("recall tool did not record use: %+v", used)
	}
	res, err = byName["memory_remember"].Execute(ctx, tool.Call{Input: json.RawMessage(`{"content":"secret","scope":"/other"}`)})
	if err != nil || !res.IsError {
		t.Fatalf("unwritable scope accepted: %+v %v", res, err)
	}
	items, _ := m.Recall(ctx, "tea", RecallScope("/user/1"), WithoutUseUpdate())
	res, err = byName["memory_forget"].Execute(ctx, tool.Call{Input: json.RawMessage(`{"id":"` + items[0].ID + `"}`)})
	if err != nil || res.IsError {
		t.Fatalf("%+v %v", res, err)
	}
	if _, ok, _ := m.Find(ctx, items[0].ID); ok {
		t.Fatal("forget did not delete")
	}
}

func TestMemoryRecallDoesNotTouchRestrictedAncestors(t *testing.T) {
	ctx := context.Background()
	m := &Unified{Store: kv.NewMemory(nil)}
	root, err := m.Remember(ctx, "restricted root fact", RememberScope("/"), WithoutInference())
	if err != nil {
		t.Fatal(err)
	}
	child, err := m.Remember(ctx, "child fact", RememberScope("/user/1"), WithoutInference())
	if err != nil {
		t.Fatal(err)
	}
	policy := scopePolicy{"r:/user/1": true}
	recall := Tools(m, ToolDefaultScope("/user/1"), ToolAccess(StaticScopeAccess(policy)))[1]
	res, err := recall.Execute(ctx, tool.Call{Input: json.RawMessage(`{"query":"fact"}`)})
	if err != nil || res.IsError {
		t.Fatalf("%+v %v", res, err)
	}
	gotRoot, _, _ := m.Find(ctx, root.ID)
	gotChild, _, _ := m.Find(ctx, child.ID)
	if gotRoot.UseCount != 0 || gotChild.UseCount != 1 {
		t.Fatalf("root=%+v child=%+v", gotRoot, gotChild)
	}
}

func TestInjectAddsCopyWithoutMutatingRequest(t *testing.T) {
	ctx := context.Background()
	m := &Unified{Store: kv.NewMemory(nil)}
	if _, err := m.Remember(ctx, "user likes tea", RememberScope("/user/1"), RememberImportance(.9)); err != nil {
		t.Fatal(err)
	}
	req := &model.Request{System: "base", Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "tea"}}}}}
	var got *model.Request
	_, err := Inject(m, InjectPolicy{Scope: "/user/1", Limit: 3}).(agent.ModelWrapper).WrapModel(func(_ context.Context, r *model.Request) (*agent.ModelResponse, error) {
		got = r
		return &agent.ModelResponse{}, nil
	})(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if got == nil || !strings.Contains(got.System, "user likes tea") || !strings.HasPrefix(got.System, "base") {
		t.Fatalf("no injection: %+v", got)
	}
	if req.System != "base" {
		t.Fatalf("request mutated: %q", req.System)
	}
}

func TestInjectMiddlewareContract(t *testing.T) {
	m := &Unified{Store: kv.NewMemory(nil)}
	if _, err := m.Remember(context.Background(), "user likes tea", RememberScope("/user/1"), WithoutInference()); err != nil {
		t.Fatal(err)
	}
	user := schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "tea"}}}
	mwtest.Check(t, Inject(m, InjectPolicy{Scope: "/user/1"}), mwtest.Case{Name: "memory-hit", Request: model.Request{Messages: []schema.Message{user}}})
}

func TestUnifiedDefaultScopeAndExtractSource(t *testing.T) {
	ctx := context.Background()
	m := &Unified{Store: kv.NewMemory(nil), Scope: "/user/1", Infer: fake.New(fake.Config{Steps: []fake.Step{
		assistantText(`[{"content":"user likes tea","kind":"preference","categories":["drink"],"importance":0.7}]`),
	}})}
	items, err := m.Extract(ctx, []schema.Message{{ID: "entry-1", Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "I like tea"}}}})
	if err != nil || len(items) != 1 || items[0].Scope != "/user/1" || items[0].Source.Entry != "entry-1" {
		t.Fatalf("%+v %v", items, err)
	}
}

func TestInjectTransformRecordsDecision(t *testing.T) {
	ctx := context.Background()
	m := &Unified{Store: kv.NewMemory(nil)}
	if _, err := m.Remember(ctx, "user likes tea", RememberScope("/user/1"), WithoutInference()); err != nil {
		t.Fatal(err)
	}
	req := &model.Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "tea"}}}}}
	plan := contextplan.NewPlan(req, catalog.Model{}, contextplan.Budget{})
	if err := InjectTransform(m, InjectPolicy{Scope: "/user/1"}).Apply(ctx, plan); err != nil {
		t.Fatal(err)
	}
	if len(plan.Trace) != 1 || plan.Trace[0].Transform != "memory_inject" || !strings.Contains(plan.Request.System, "user likes tea") {
		t.Fatalf("%+v system %q", plan.Trace, plan.Request.System)
	}
	if req.System != "" {
		t.Fatal("transform input mutated")
	}
}

func TestInjectUsesLatestUserTextAfterToolResult(t *testing.T) {
	m := &Unified{Store: kv.NewMemory(nil)}
	if _, err := m.Remember(context.Background(), "user likes tea", RememberScope("/user/1"), WithoutInference()); err != nil {
		t.Fatal(err)
	}
	mw := Inject(m, InjectPolicy{Scope: "/user/1"}).(agent.ModelWrapper)
	called := false
	next := agent.ModelHandler(func(_ context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
		called = true
		if !strings.Contains(req.System, "user likes tea") {
			t.Fatalf("missing injection: %q", req.System)
		}
		return &agent.ModelResponse{}, nil
	})
	msgs := []schema.Message{
		{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "tea"}}},
		{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockToolResult, ToolCallID: "c1", ToolName: "memory_recall"}}},
	}
	if _, err := mw.WrapModel(next)(context.Background(), &agent.ModelRequest{Messages: msgs}); err != nil || !called {
		t.Fatalf("called=%v err=%v", called, err)
	}
}

type failingPutStore struct{ kv.Store }

func (s failingPutStore) Put(context.Context, []string, string, any, ...kv.PutOption) error {
	return errFailingPut
}

var errFailingPut = errors.New("put failed")

func TestExtractReturnsRememberErrors(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: `[{"content":"user likes tea","kind":"preference","importance":0.8}]`}}}}}})
	m := &Unified{Store: failingPutStore{Store: kv.NewMemory(nil)}, Infer: fm}
	items, err := m.Extract(context.Background(), []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "I like tea"}}}})
	if err == nil || len(items) != 0 {
		t.Fatalf("items=%+v err=%v", items, err)
	}
}

type captureEmbedder struct{ texts []string }

func (e *captureEmbedder) Embed(_ context.Context, texts []string) ([][]float32, error) {
	e.texts = append(e.texts, texts...)
	out := make([][]float32, len(texts))
	for i := range texts {
		out[i] = []float32{1, 0}
	}
	return out, nil
}

func TestRememberIndexesOnlyMemoryFields(t *testing.T) {
	emb := &captureEmbedder{}
	m := &Unified{Store: kv.NewMemory(&kv.Index{Embed: emb})}
	it, err := m.Remember(context.Background(), "user likes tea", WithoutInference())
	if err != nil {
		t.Fatal(err)
	}
	if len(emb.texts) != 1 || !strings.Contains(emb.texts[0], "user likes tea") || strings.Contains(emb.texts[0], it.ID) || strings.Contains(emb.texts[0], "last_used") {
		t.Fatalf("bad index text %q", emb.texts)
	}
}
