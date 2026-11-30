package agentkit

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/session"
)

func slMsg(id string, role schema.Role, text string) schema.Message {
	return schema.Message{ID: id, Role: role, Content: []schema.Block{{Type: schema.BlockText, Text: text}}}
}

type slFixture struct {
	t   *testing.T
	ctx context.Context
	st  session.Store
	l   *SessionLog
	m   model.Model
}

func newSLFixture(t *testing.T) *slFixture {
	st := session.NewMemory()
	l := NewSessionLog(st)
	t.Cleanup(func() { l.Close() })
	return &slFixture{t: t, ctx: context.Background(), st: st, l: l, m: fake.New(fake.Config{Info: model.Info{Provider: "fake", Model: "m"}})}
}

// request records req and checks the session reproduces it.
func (f *slFixture) request(req *model.Request) {
	f.t.Helper()
	if err := f.l.recordRequest(f.ctx, "t", "agent", f.m, req); err != nil {
		f.t.Fatalf("recordRequest: %v", err)
	}
	r, err := f.st.Open(f.ctx, "t", session.ReadOnly)
	if err != nil {
		f.t.Fatal(err)
	}
	defer r.Close()
	v, err := session.Load(f.ctx, r)
	if err != nil {
		f.t.Fatal(err)
	}
	if v.System.Prompt() != req.System || !sameJSON(v.System.Tools, req.Tools) || !sameJSON(v.Messages, req.Messages) {
		gotV, _ := json.Marshal(v.Messages)
		want, _ := json.Marshal(req.Messages)
		f.t.Fatalf("view does not reproduce the request:\nsystem %q / %q\nmessages %s\nwant     %s", v.System.Prompt(), req.System, gotV, want)
	}
	if v.Model.Model != "fake:m" {
		f.t.Fatalf("model %+v", v.Model)
	}
}

func (f *slFixture) reply(ms ...schema.Message) {
	f.t.Helper()
	if err := f.l.recordReply(f.ctx, "t", "agent", ms); err != nil {
		f.t.Fatalf("recordReply: %v", err)
	}
}

func (f *slFixture) types() string {
	f.t.Helper()
	r, _ := f.st.Open(f.ctx, "t", session.ReadOnly)
	defer r.Close()
	es, _ := session.All(f.ctx, r)
	var out []string
	for _, e := range es {
		out = append(out, e.Type)
	}
	return strings.Join(out, " ")
}

func TestSessionLogAppendsOnlyWhatIsNew(t *testing.T) {
	f := newSLFixture(t)
	u1, a1 := slMsg("u1", schema.RoleUser, "q"), slMsg("a1", schema.RoleAssistant, "a")
	tools := []model.ToolDef{{Name: "read", InputSchema: json.RawMessage(`{}`)}}
	f.request(&model.Request{System: "sys", Tools: tools, Messages: []schema.Message{u1}})
	f.reply(a1)
	u2 := slMsg("u2", schema.RoleUser, "q2")
	f.request(&model.Request{System: "sys", Tools: tools, Messages: []schema.Message{u1, a1, u2}})
	if got := f.types(); got != "model system message message message" {
		t.Fatalf("entries: %s", got)
	}
	// settings, prompt and tools change: one Model and one System entry
	temp := 0.2
	f.request(&model.Request{System: "sys 2", Temperature: &temp, Tools: append(tools, model.ToolDef{Name: "write"}), Messages: []schema.Message{u1, a1, u2}})
	if got := f.types(); !strings.HasSuffix(got, "message model system") {
		t.Fatalf("entries: %s", got)
	}
	// tools reordered: a reset patch keeps the request's order
	f.request(&model.Request{System: "sys 2", Temperature: &temp, Tools: []model.ToolDef{{Name: "write"}, tools[0]}, Messages: []schema.Message{u1, a1, u2}})
}

func TestSessionLogRecordsRequestOnlyEditsAsContextEdits(t *testing.T) {
	f := newSLFixture(t)
	u1, a1, u2 := slMsg("u1", schema.RoleUser, "q"), slMsg("a1", schema.RoleAssistant, "long output"), slMsg("u2", schema.RoleUser, "q2")
	f.request(&model.Request{Messages: []schema.Message{u1}})
	f.reply(a1)
	f.request(&model.Request{Messages: []schema.Message{u1, a1, u2}})
	// middleware clears a1's content and drops u1 from this request only
	cleared := slMsg("a1", schema.RoleAssistant, "[cleared]")
	f.request(&model.Request{Messages: []schema.Message{cleared, u2}})
	if got := f.types(); !strings.HasSuffix(got, "context_edit context_edit") || strings.Contains(got, "compaction") {
		t.Fatalf("entries: %s", got)
	}
}

func TestSessionLogBranchesARetriedStep(t *testing.T) {
	f := newSLFixture(t)
	u1 := slMsg("u1", schema.RoleUser, "q")
	f.request(&model.Request{Messages: []schema.Message{u1}})
	f.reply(slMsg("a1", schema.RoleAssistant, "first attempt"))
	// the step failed after the reply was recorded and runs again
	f.request(&model.Request{Messages: []schema.Message{u1}})
	f.reply(slMsg("a2", schema.RoleAssistant, "second attempt"))
	f.request(&model.Request{Messages: []schema.Message{u1, slMsg("a2", schema.RoleAssistant, "second attempt"), slMsg("u2", schema.RoleUser, "next")}})
	if got := f.types(); got != "model message message label message message" {
		t.Fatalf("entries: %s", got)
	}
	// the abandoned attempt stays in the log, labelled
	r, _ := f.st.Open(f.ctx, "t", session.ReadOnly)
	defer r.Close()
	es, _ := session.All(f.ctx, r)
	lb, _ := session.Label.Decode(es[3])
	if lb.Target != es[2].ID || lb.Label != "retried" || es[3].Parent != es[1].ID {
		t.Fatalf("label %+v parent %q", lb, es[3].Parent)
	}
}

func TestSessionLogResetsWhenHistoryIsRewritten(t *testing.T) {
	f := newSLFixture(t)
	var hist []schema.Message
	for i, txt := range []string{"q1", "a1", "q2", "a2", "q3"} {
		role := schema.RoleUser
		if i%2 == 1 {
			role = schema.RoleAssistant
		}
		hist = append(hist, slMsg(txt, role, txt))
	}
	f.request(&model.Request{Messages: hist})
	// a summary fold: a new message in front of the kept tail
	summary := slMsg("sum", schema.RoleUser, "summary of q1..a1")
	folded := []schema.Message{summary, hist[2], hist[3], hist[4]}
	f.request(&model.Request{Messages: folded})
	if got := f.types(); !strings.Contains(got, "compaction message message message message") {
		t.Fatalf("entries: %s", got)
	}
	// later requests on the folded history only append
	f.reply(slMsg("a3", schema.RoleAssistant, "a3"))
	f.request(&model.Request{Messages: append(folded, slMsg("a3", schema.RoleAssistant, "a3"), slMsg("q4", schema.RoleUser, "q4"))})
	if got := f.types(); strings.Count(got, "compaction") != 1 {
		t.Fatalf("entries: %s", got)
	}
}

func TestSessionLogIDs(t *testing.T) {
	l := NewSessionLog(session.NewMemory())
	if l.SessionID("t1") != "t1" {
		t.Fatal("valid thread ids are kept")
	}
	sub := l.SessionID("t1/task/call_1")
	if !strings.HasPrefix(sub, "t-") || sub == l.SessionID("t1/task/call_2") || len(sub) > 64 {
		t.Fatalf("sub-agent thread id %q", sub)
	}
}
