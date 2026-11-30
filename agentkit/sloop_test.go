package agentkit_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/session"
	"github.com/threads3/threads3/tool"
)

var errSessionCrash = errors.New("chaos: session append crash")

// chaosStore fails the failAt-th Append of any handle (nothing of that
// append is stored, as after a crash before the write).
type chaosStore struct {
	session.Store
	mu      sync.Mutex
	failAt  int
	appends int
}

func (c *chaosStore) check() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.appends++
	if c.failAt > 0 && c.appends == c.failAt {
		return errSessionCrash
	}
	return nil
}

type chaosHandle struct {
	session.Handle
	st *chaosStore
}

func (h chaosHandle) Append(ctx context.Context, es ...session.Entry) ([]session.Entry, error) {
	if err := h.st.check(); err != nil {
		return nil, err
	}
	return h.Handle.Append(ctx, es...)
}

func (c *chaosStore) Create(ctx context.Context, hd session.Header) (session.Handle, error) {
	h, err := c.Store.Create(ctx, hd)
	if err != nil {
		return nil, err
	}
	return chaosHandle{h, c}, nil
}

func (c *chaosStore) Open(ctx context.Context, id string, a session.Access) (session.Handle, error) {
	h, err := c.Store.Open(ctx, id, a)
	if err != nil {
		return nil, err
	}
	return chaosHandle{h, c}, nil
}

func chaosModel() model.Model {
	return model.FromFunc(model.Info{Provider: "fake", Model: "chaos"}, model.Capabilities{Tools: true},
		func(_ context.Context, req *model.Request) (*schema.Message, error) {
			for _, msg := range req.Messages {
				for _, b := range msg.Content {
					if b.Type == schema.BlockToolResult {
						return &schema.Message{ID: "m2", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
							Content: []schema.Block{{Type: schema.BlockText, Text: "all done"}}}, nil
					}
				}
			}
			return &schema.Message{ID: "m1", Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{
				{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "lookup", Input: []byte(`{"key":"a"}`)},
				{Type: schema.BlockToolUse, ToolCallID: "c2", ToolName: "lookup", Input: []byte(`{"key":"b"}`)},
				{Type: schema.BlockToolUse, ToolCallID: "c3", ToolName: "send_mail", Input: []byte(`{"to":"ops"}`)},
			}}, nil
		})
}

type lookupIn struct {
	Key string `json:"key"`
}

type sendIn struct {
	To string `json:"to"`
}

func chaosAgent(t *testing.T, st session.Store, reads, sends *atomic.Int32) *agentkit.Agent {
	t.Helper()
	read := tool.ReadOnly("lookup", "lookup value", func(_ context.Context, in lookupIn) (string, error) {
		reads.Add(1)
		return "val:" + in.Key, nil
	})
	send := tool.External("send_mail", "send mail", func(_ context.Context, in sendIn) (string, error) {
		sends.Add(1)
		return "sent:" + in.To, nil
	})
	a, err := agentkit.New(chaosModel(), agentkit.WithSessionStore(st), agentkit.WithTools(read, send), agentkit.WithMaxParallelTools(1))
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// A storage crash at every append of a multi-tool turn: recovery from the
// session alone finishes the turn, and the external side effect runs
// exactly once (an effect marked but not recorded asks for a verdict).
func TestSessionLoopChaosRecovery(t *testing.T) {
	ctx := context.Background()
	base := &chaosStore{Store: session.NewMemory()}
	var br, bs atomic.Int32
	res, err := chaosAgent(t, base, &br, &bs).Invoke(ctx, "t", agentkit.Prompt("go"))
	if err != nil || res.Text() != "all done" || br.Load() != 2 || bs.Load() != 1 {
		t.Fatalf("baseline: %v %q reads=%d sends=%d", err, res.Text(), br.Load(), bs.Load())
	}
	total := base.appends
	for k := 1; k <= total; k++ {
		t.Run(fmt.Sprintf("crash_append_%d", k), func(t *testing.T) {
			st := &chaosStore{Store: session.NewMemory(), failAt: k}
			var reads, sends atomic.Int32
			if _, err := chaosAgent(t, st, &reads, &sends).Invoke(ctx, "t", agentkit.Prompt("go")); !errors.Is(err, errSessionCrash) {
				t.Fatalf("append %d: want the injected crash, got %v", k, err)
			}
			st.failAt = 0
			a := chaosAgent(t, st, &reads, &sends)
			in := agentkit.Continue()
			if k == 1 {
				in = agentkit.Prompt("go") // nothing was stored
			}
			res, err := a.Invoke(ctx, "t", in)
			if err != nil {
				t.Fatalf("append %d: recovery: %v", k, err)
			}
			if res.Interrupted() {
				reqs := agentkit.Requests(res)
				for _, r := range reqs {
					if r.Kind != agentkit.KindOutcomeUnknown || r.Tool != "send_mail" {
						t.Fatalf("append %d: interrupt %+v", k, r)
					}
				}
				if res, err = a.Invoke(ctx, "t", agentkit.Decide(res, func(agentkit.ApprovalRequest) agentkit.Decision {
					return agentkit.Decision{Type: agentkit.Applied, Message: "verified"}
				})); err != nil {
					t.Fatalf("append %d: reconcile: %v", k, err)
				}
			}
			if res.Text() != "all done" || sends.Load() != 1 {
				t.Fatalf("append %d: text %q, side effect ran %d times", k, res.Text(), sends.Load())
			}
			checkSessionView(t, st, "t", res)
		})
	}
}

// checkSessionView: the session's view is the thread's conversation.
func checkSessionView(t *testing.T, st session.Store, thread string, res *agentkit.Result) {
	t.Helper()
	h, err := st.Open(context.Background(), agentkit.SessionID(thread), session.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	v, err := session.Load(context.Background(), h)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := json.Marshal(v.Messages)
	want, _ := json.Marshal(res.Messages)
	if string(got) != string(want) {
		t.Fatalf("session view differs from the thread:\nsession %s\nthread  %s", got, want)
	}
}

// Threads survive a restart on a JSONL store: approvals answered by a
// new process (a new store and agent on the same directory).
func TestSessionLoopRestartsFromJSONL(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	var weather, sends atomic.Int32
	send := tool.Func(tool.Spec{Name: "send_email", Version: "1", Effect: tool.EffectExternalWrite, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(_ context.Context, c tool.Call) (tool.Result, error) {
			sends.Add(1)
			return tool.TextResult("sent "+string(c.Input), false), nil
		})
	// the model is stateless; one scripted fake serves both processes
	m := fake.New(fake.Config{Steps: []fake.Step{
		calls([3]string{"c1", "weather", `{"city":"Oslo"}`}, [3]string{"c2", "send_email", `{"to":"a"}`}),
		text("done"),
	}})
	build := func() *agentkit.Agent {
		a, err := agentkit.New(m, agentkit.WithSessionStore(session.NewJSONL(dir)), agentkit.WithTools(weatherTool(&weather), send),
			agentkit.WithMiddleware(agentkit.HumanInTheLoop(map[string]agentkit.InterruptConfig{"send_*": {}})))
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	res, err := build().Invoke(ctx, "thread/with/slashes", agentkit.Prompt("go"))
	if err != nil || len(agentkit.Requests(res)) != 1 || weather.Load() != 1 {
		t.Fatalf("first run: %v %+v weather=%d", err, res.Interrupts, weather.Load())
	}
	// another process: the pause is read from the log
	a := build()
	snap, err := a.State(ctx, "thread/with/slashes")
	if err != nil || len(snap.Interrupts) != 1 {
		t.Fatalf("state after restart: %+v %v", snap, err)
	}
	res, err = a.Invoke(ctx, "thread/with/slashes", agentkit.ApproveAll(&agentkit.Result{Interrupts: snap.Interrupts}))
	if err != nil || res.Text() != "done" || weather.Load() != 1 || sends.Load() != 1 {
		t.Fatalf("resumed: %v %q weather=%d sends=%d", err, res.Text(), weather.Load(), sends.Load())
	}
	checkSessionView(t, session.NewJSONL(dir), "thread/with/slashes", res)
}

// New input while a step is paused drops it: a finished call's recorded
// result leaves the conversation (as uncommitted kernel results do).
func TestSessionLoopNewInputDropsPendingWork(t *testing.T) {
	ctx := context.Background()
	var weather atomic.Int32
	send := tool.Func(tool.Spec{Name: "send_email", Version: "1", Effect: tool.EffectExternalWrite, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("sent", false), nil })
	m := fake.New(fake.Config{Steps: []fake.Step{
		calls([3]string{"c1", "weather", `{"city":"Oslo"}`}, [3]string{"c2", "send_email", `{"to":"a"}`}),
		text("never mind then"),
	}})
	st := session.NewMemory()
	a, _ := agentkit.New(m, agentkit.WithSessionStore(st), agentkit.WithTools(weatherTool(&weather), send),
		agentkit.WithMiddleware(agentkit.HumanInTheLoop(map[string]agentkit.InterruptConfig{"send_*": {}})))
	if res, err := a.Invoke(ctx, "t", agentkit.Prompt("go")); err != nil || !res.Interrupted() {
		t.Fatalf("%v %v", res, err)
	}
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("forget it"))
	if err != nil || res.Text() != "never mind then" {
		t.Fatalf("%q %v", res.Text(), err)
	}
	for _, msg := range res.Messages {
		for _, b := range msg.Content {
			if b.Type == schema.BlockToolResult {
				t.Fatalf("a dropped call's result is in the thread: %+v", msg)
			}
		}
	}
	checkSessionView(t, st, "t", res)
}

// Message entries no task outcome claims (a torn append) are hidden.
func TestSessionLoopHidesOrphanMessages(t *testing.T) {
	ctx := context.Background()
	st := session.NewMemory()
	a, _ := agentkit.New(fake.Script(fake.Reply("one"), fake.Reply("two")), agentkit.WithSessionStore(st))
	if _, err := a.Invoke(ctx, "t", agentkit.Prompt("first")); err != nil {
		t.Fatal(err)
	}
	h, _ := st.Open(ctx, "t", session.ReadWrite)
	h.Append(ctx, session.Message.MustNew(agentkit.AssistantText("half-written")))
	h.Close()
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("second"))
	if err != nil || res.Text() != "two" {
		t.Fatalf("%q %v", res.Text(), err)
	}
	for _, m := range res.Messages {
		if strings.Contains(agentkit.TextOf(m), "half-written") {
			t.Fatal("an orphan message reached the thread")
		}
	}
	checkSessionView(t, st, "t", res)
}

// The session's write handle is the thread's lock across agents and
// processes sharing a store.
func TestSessionLoopMultitaskAcrossAgents(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	release, entered := make(chan struct{}), make(chan struct{})
	slow := tool.ReadOnly("slow", "waits", func(context.Context, struct{}) (string, error) {
		close(entered)
		<-release
		return "ok", nil
	})
	a, _ := agentkit.New(fake.Script(fake.Call("slow", map[string]any{}), fake.Reply("done")),
		agentkit.WithSessionStore(session.NewJSONL(dir)), agentkit.WithTools(slow))
	b, _ := agentkit.New(fake.Script(fake.Reply("other")), agentkit.WithSessionStore(session.NewJSONL(dir)),
		agentkit.WithMultitask(kernel.MultitaskReject))
	done := make(chan error)
	go func() {
		_, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
		done <- err
	}()
	<-entered
	if _, err := b.Invoke(ctx, "t", agentkit.Prompt("me too")); !errors.Is(err, kernel.ErrThreadBusy) {
		t.Fatalf("second agent: %v, want ErrThreadBusy", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if res, err := b.Invoke(ctx, "t", agentkit.Prompt("now")); err != nil || res.Text() != "other" {
		t.Fatalf("after the first finished: %q %v", res.Text(), err)
	}
}

func TestSessionStoreOptions(t *testing.T) {
	st := session.NewMemory()
	if _, err := agentkit.New(fake.Script(), agentkit.WithSessionStore(st), agentkit.WithSessionLog(agentkit.NewSessionLog(st))); err == nil {
		t.Fatal("a session log sharing the session store was accepted")
	}
	if _, err := agentkit.New(fake.Script(), agentkit.WithSessionStore(nil)); err == nil {
		t.Fatal("WithSessionStore(nil) accepted")
	}
}

// Durability modes: async/exit flush at the invocation's end; the thread
// is still fully recoverable (the crash tests above run sync).
func TestSessionLoopDurabilityModes(t *testing.T) {
	ctx := context.Background()
	for _, d := range []kernel.Durability{kernel.DurabilitySync, kernel.DurabilityAsync, kernel.DurabilityExit} {
		t.Run(string(d), func(t *testing.T) {
			st := session.NewMemory()
			a, err := agentkit.New(fake.Script(fake.Call("echo", map[string]any{"q": "x"}), fake.Reply("done")),
				agentkit.WithSessionStore(st), agentkit.WithDurability(d),
				agentkit.WithTools(tool.ReadOnly("echo", "echo", func(_ context.Context, in lookupIn) (string, error) { return "val:" + in.Key, nil })))
			if err != nil {
				t.Fatal(err)
			}
			res, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
			if err != nil || res.Text() != "done" {
				t.Fatalf("%q %v", res.Text(), err)
			}
			// a reader on the same store rebuilds the thread (the end-of-run flush landed)
			b, err := agentkit.New(fake.Script(fake.Reply("again")), agentkit.WithSessionStore(st))
			if err != nil {
				t.Fatal(err)
			}
			snap, err := b.State(ctx, "t")
			if err != nil || len(agentkit.Messages.Get(snap.State)) == 0 {
				t.Fatalf("state after reload: %+v %v", snap, err)
			}
		})
	}
}
