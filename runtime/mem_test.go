package runtime_test

// Long-term memory (§9): tool registration, injection ordering/cap,
// secret rejection, cross-task retrieval.

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/instructions"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/memory"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

func memEngine(t *testing.T, st store.Store, m model.Model) *runtime.Engine {
	t.Helper()
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": m},
		Tools:  tool.NewRegistry(), Workdir: t.TempDir(),
		Retry:  fastRetry(),
		Memory: memory.NewProjectStore(st, ""),
	})
	if err != nil {
		t.Fatalf("runtime.New: %v", err)
	}
	t.Cleanup(func() { e.Close() })
	return e
}

func memDef() agent.Definition {
	return agent.Definition{
		Name: "t", Instructions: "test",
		Tools:  []string{"memory_write", "memory_search", "memory_delete"},
		Model:  "fake",
		Policy: policy.Config{Mode: policy.ModeFullAuto},
	}
}

func TestMemoryTools(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("m1", "memory_write", json.RawMessage(
			`{"content":"prefers tabs","kind":"project"}`))},
		{Message: toolMsg("m2", "memory_search", json.RawMessage(
			`{"query":"tabs"}`))},
		{Message: toolMsg("m3", "memory_write", json.RawMessage(
			`{"content":"token sk-abc","kind":"project"}`))},
		{Message: textMsg("done")},
	}})
	st := testStore(t)
	e := memEngine(t, st, fm)
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: memDef(), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)

	// m2's result contains the entry id and content.
	var wrote, found bool
	for _, c := range v.Calls {
		if c.Result == nil {
			continue
		}
		txt := c.Result.Content[0].Text
		if c.CallID == "m1" && strings.Contains(txt, "mem_") {
			wrote = true
		}
		if c.CallID == "m2" && strings.Contains(txt, "prefers tabs") {
			found = true
		}
		if c.CallID == "m3" && (!c.Result.IsError ||
			!strings.Contains(txt, "secret")) {
			t.Fatalf("secret write not rejected: %s", txt)
		}
	}
	if !wrote || !found {
		t.Fatalf("wrote=%v found=%v", wrote, found)
	}
	// memory.written event was emitted.
	evs, _ := e.ReadEvents(context.Background(), ref.RunID, 0, 0)
	var saw bool
	for _, ev := range evs {
		if ev.Type == schema.EventMemoryWritten {
			saw = true
		}
	}
	if !saw {
		t.Fatal("no memory.written event")
	}
	// Stored entry lists with source = run id.
	mem, _ := memory.NewProjectStore(st, "local").List(context.Background(), "")
	if len(mem) != 1 || mem[0].Source != ref.RunID {
		t.Fatalf("stored: %+v", mem)
	}
}

func TestMemoryInjection(t *testing.T) {
	st := testStore(t)
	mem := memory.NewProjectStore(st, "local")
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if _, err := mem.Add(ctx, memory.Entry{Kind: memory.KindProject,
			Content: fmt.Sprintf("project note %d", i)}); err != nil {
			t.Fatal(err)
		}
	}
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: textMsg("r1")},
		{Message: textMsg("r2")},
	}})
	e, err := runtime.New(ctx, runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fm},
		Tools:  tool.NewRegistry(), Workdir: t.TempDir(),
		Retry:  fastRetry(),
		Memory: mem,
		Instructions: func() ([]instructions.File, error) {
			return []instructions.File{{Path: "AGENTS.md", Content: "DO X"}}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ref, err := e.Submit(ctx, runtime.SubmitRequest{
		Definition: memDef(), Input: runtime.TextInput("hello")})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(ctx, ref.RunID)
	msg := v.Messages[0].Message.Content
	// Order: <project_instructions> then <memories> then user text.
	var instrAt, memAt, userAt = -1, -1, -1
	for i, b := range msg {
		if b.Type != schema.BlockText {
			continue
		}
		switch {
		case strings.Contains(b.Text, "<project_instructions"):
			instrAt = i
		case strings.Contains(b.Text, "<memories>"):
			memAt = i
		case b.Text == "hello":
			userAt = i
		}
	}
	if !(instrAt >= 0 && memAt > instrAt && userAt > memAt) {
		t.Fatalf("order: instr=%d mem=%d user=%d blocks=%v",
			instrAt, memAt, userAt, msg)
	}
	var memBlock string
	for _, b := range msg {
		if strings.Contains(b.Text, "<memories>") {
			memBlock = b.Text
		}
	}
	if !strings.Contains(memBlock, "verify before relying on them") ||
		!strings.Contains(memBlock, "project note 0") {
		t.Fatalf("memories block: %s", memBlock)
	}

	// Second run on the task does NOT re-inject.
	ref2, err := e.Enqueue(ctx, runtime.EnqueueInput{
		TaskID: ref.TaskID, Content: runtime.TextInput("again")})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref2.RunID, store.RunSucceeded)
	v2, _ := e.Get(ctx, ref2.RunID)
	// Run 2's new user message (the one carrying "again") has no
	// memories block; the copied context may legitimately contain one.
	for _, m := range v2.Messages {
		if m.Message.Role != schema.RoleUser {
			continue
		}
		hasAgain, hasMem := false, false
		for _, b := range m.Message.Content {
			if b.Text == "again" {
				hasAgain = true
			}
			if strings.Contains(b.Text, "<memories>") {
				hasMem = true
			}
		}
		if hasAgain && hasMem {
			t.Fatalf("re-injected memories in new input: %v", m.Message.Content)
		}
	}
}

// TestMemoryInjectionCap: many entries bound the block near ~4k est
// tokens and the newest 20 per kind win.
func TestMemoryInjectionCap(t *testing.T) {
	st := testStore(t)
	mem := memory.NewProjectStore(st, "local")
	ctx := context.Background()
	for i := 0; i < 60; i++ {
		if _, err := mem.Add(ctx, memory.Entry{Kind: memory.KindProject,
			Content: fmt.Sprintf("entry %03d %s", i,
				strings.Repeat("x", 200))}); err != nil {
			t.Fatal(err)
		}
	}
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("r")}}})
	e := memEngine(t, st, fm)
	ref, err := e.Submit(ctx, runtime.SubmitRequest{
		Definition: memDef(), Input: runtime.TextInput("hi")})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(ctx, ref.RunID)
	var memBlock string
	for _, b := range v.Messages[0].Message.Content {
		if strings.Contains(b.Text, "<memories>") {
			memBlock = b.Text
		}
	}
	if len(memBlock)/4 > 5000 {
		t.Fatalf("block too large: %d est tokens", len(memBlock)/4)
	}
	// Newest-first: entry 059 must be in, entry 000 must not.
	if !strings.Contains(memBlock, "entry 059") ||
		strings.Contains(memBlock, "entry 000") {
		t.Fatalf("selection wrong:\n%s", memBlock)
	}
}

// TestMemoryCrossTask: an entry written by one task is searchable and
// injected for another task.
func TestMemoryCrossTask(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	mem := memory.NewProjectStore(st, "local")
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: textMsg("a")}, {Message: textMsg("b")},
	}})
	e := memEngine(t, st, fm)
	if _, err := mem.Add(ctx, memory.Entry{Kind: memory.KindProject,
		Content: "the build uses make", Source: "run_old"}); err != nil {
		t.Fatal(err)
	}
	def := agent.Definition{
		Name: "t", Model: "fake", Tools: []string{"memory_search"},
		Policy: policy.Config{Mode: policy.ModeFullAuto},
	}
	ref, err := e.Submit(ctx, runtime.SubmitRequest{
		Definition: def, Input: runtime.TextInput("hi")})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(ctx, ref.RunID)
	found := false
	for _, b := range v.Messages[0].Message.Content {
		if strings.Contains(b.Text, "the build uses make") {
			found = true
		}
	}
	if !found {
		t.Fatal("memory from another task not injected")
	}
}

// Agent-private memories (design 21 T3): kind=agent belongs to the writing
// agent; other agents neither find, delete nor get them injected.
func TestAgentPrivateMemory(t *testing.T) {
	st := testStore(t)
	write := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("w1", "memory_write", json.RawMessage(`{"content":"客户偏好邮件联系","kind":"agent"}`))},
		{Message: textMsg("ok")},
	}})
	e := memEngine(t, st, write)
	defA := memDef()
	defA.Name = "agent-a"
	ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: defA, Input: runtime.TextInput("remember")})
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	e.Close()
	all, _ := memory.NewProjectStore(st, "local").List(context.Background(), "")
	if len(all) != 1 || all[0].Kind != "agent:agent-a" {
		t.Fatalf("stored: %+v", all)
	}
	id := all[0].ID

	search := func(name string) string {
		fm := fake.New(fake.Config{Steps: []fake.Step{
			{Message: toolMsg("s1", "memory_search", json.RawMessage(`{"query":"邮件联系"}`))},
			{Message: toolMsg("d1", "memory_delete", json.RawMessage(`{"id":"`+id+`"}`))},
			{Message: textMsg("done")},
		}})
		e2 := memEngine(t, st, fm)
		def := memDef()
		def.Name = name
		r, _ := e2.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("q")})
		mustTerminal(t, e2, r.RunID, store.RunSucceeded)
		v, _ := e2.Get(context.Background(), r.RunID)
		e2.Close()
		var b strings.Builder
		for _, c := range v.Calls {
			if c.Result != nil {
				for _, x := range c.Result.Content {
					b.WriteString(c.Name + ":" + x.Text + "\n")
				}
			}
		}
		// the startup <memories> block
		for _, m := range viewMessages(v) {
			for _, x := range m.Content {
				if strings.HasPrefix(x.Text, "<memories>") {
					b.WriteString("block:" + x.Text + "\n")
				}
			}
		}
		return b.String()
	}
	other := search("agent-b")
	if strings.Contains(other, "邮件联系") || !strings.Contains(other, "not found") {
		t.Fatalf("agent-b saw or deleted agent-a's memory:\n%s", other)
	}
	if left, _ := memory.NewProjectStore(st, "local").List(context.Background(), ""); len(left) != 1 {
		t.Fatal("agent-b deleted agent-a's memory")
	}
	own := search("agent-a")
	if !strings.Contains(own, "memory_search:") || !strings.Contains(own, "邮件联系") {
		t.Fatalf("agent-a lost its memory:\n%s", own)
	}
}
