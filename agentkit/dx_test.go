package agentkit_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/tool"
)

func TestToolLifecycleStreamEvents(t *testing.T) {
	type in struct {
		City string `json:"city"`
	}
	weather := tool.ReadOnly("weather", "Weather", func(_ context.Context, a in) (string, error) {
		return "sunny in " + a.City, nil
	})
	m := fake.Script(
		fake.CallID("c1", "weather", map[string]any{"city": "Oslo"}),
		fake.Reply("Sunny!"),
	)
	a, err := agentkit.New(m, agentkit.WithTools(weather))
	if err != nil {
		t.Fatal(err)
	}

	var starts, results []*agentkit.ToolEvent
	var text strings.Builder
	for ev, err := range a.StreamChat(context.Background(), "t1", "Weather in Oslo?") {
		if err != nil {
			t.Fatal(err)
		}
		switch ev.Kind {
		case agentkit.EventToolStart:
			starts = append(starts, ev.Tool)
		case agentkit.EventToolResult:
			results = append(results, ev.Tool)
		case agentkit.EventText:
			text.WriteString(ev.Text)
		}
	}
	if len(starts) != 1 || starts[0].ID != "c1" || starts[0].Name != "weather" || string(starts[0].Input) != `{"city":"Oslo"}` {
		t.Fatalf("starts = %+v", starts)
	}
	if len(results) != 1 || results[0].ID != "c1" || results[0].Output != "sunny in Oslo" || results[0].IsError {
		t.Fatalf("results = %+v", results)
	}
	if text.String() != "Sunny!" {
		t.Fatalf("text = %q", text.String())
	}
}

func TestChatStreamTextApproveAndInspector(t *testing.T) {
	send := tool.External("send", "Send", func(_ context.Context, _ struct{}) (string, error) {
		return "sent", nil
	})
	log := agentkit.NewModelLog(10)
	m := fake.Script(
		fake.Call("send", nil),
		fake.Reply("All sent."),
	)
	a, err := agentkit.New(m,
		agentkit.WithTools(send),
		agentkit.WithModelLog(log),
		agentkit.WithMiddleware(agentkit.HumanInTheLoop(map[string]agentkit.InterruptConfig{"send": {}})),
	)
	if err != nil {
		t.Fatal(err)
	}

	res, err := a.Chat(context.Background(), "t-dx", "send it")
	if err != nil || !res.Interrupted() {
		t.Fatalf("Chat = %+v err=%v", res, err)
	}
	res, err = a.Approve(context.Background(), "t-dx", res)
	if err != nil || res.Interrupted() || res.Text() != "All sent." {
		t.Fatalf("Approve = %+v err=%v", res, err)
	}

	// InspectHandler automatically exposes ModelLog
	req := httptest.NewRequest(http.MethodGet, "/info", nil)
	rec := httptest.NewRecorder()
	a.InspectHandler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"model_io":true`) {
		t.Fatalf("inspect /info = %d %s", rec.Code, rec.Body.String())
	}

	// StreamText returns plain text and ErrInterrupted on approval pauses
	m2 := fake.Script(fake.Reply("hello world"))
	a2, _ := agentkit.New(m2)
	var out strings.Builder
	for chunk, err := range a2.StreamText(context.Background(), "", "hi") {
		if err != nil {
			t.Fatal(err)
		}
		out.WriteString(chunk)
	}
	if out.String() != "hello world" {
		t.Fatalf("StreamText = %q", out.String())
	}

	m3 := fake.Script(fake.Call("send", nil), fake.Reply("done"))
	a3, _ := agentkit.New(m3,
		agentkit.WithTools(send),
		agentkit.WithMiddleware(agentkit.HumanInTheLoop(map[string]agentkit.InterruptConfig{"send": {}})),
	)
	var gotErr error
	for _, err := range a3.StreamText(context.Background(), "t3", "send") {
		if err != nil {
			gotErr = err
		}
	}
	if !errors.Is(gotErr, agentkit.ErrInterrupted) {
		t.Fatalf("expected ErrInterrupted, got %v", gotErr)
	}
	// StreamText with empty thread ID names the generated thread on interrupt.
	m4 := fake.Script(fake.Call("send", nil), fake.Reply("done"))
	a4, _ := agentkit.New(m4,
		agentkit.WithTools(send),
		agentkit.WithMiddleware(agentkit.HumanInTheLoop(map[string]agentkit.InterruptConfig{"send": {}})),
	)
	gotErr = nil
	for _, err := range a4.StreamText(context.Background(), "", "send") {
		if err != nil {
			gotErr = err
		}
	}
	if !errors.Is(gotErr, agentkit.ErrInterrupted) || strings.HasSuffix(gotErr.Error(), "on thread ") {
		t.Fatalf("expected generated thread id in error, got %v", gotErr)
	}
}

func TestStreamCollectRejectDecideThreadAndDebug(t *testing.T) {
	ctx := context.Background()
	ping := tool.NoArgs("ping", "Ping service", func(context.Context) (string, error) {
		return "pong", nil
	})
	var ranSend bool
	send := tool.External("send", "Send mail", func(context.Context, struct{}) (string, error) {
		ranSend = true
		return "sent", nil
	})
	var debugBuf bytes.Buffer
	m := fake.Script(
		fake.Call("ping", nil),
		fake.Reply("ponged"),
		fake.Call("send", nil),
		fake.Reply("rejected ok"),
	)
	a, err := agentkit.New(m,
		agentkit.WithTools(ping, send),
		agentkit.WithDebug(&debugBuf),
		agentkit.WithMiddleware(agentkit.HumanInTheLoop(map[string]agentkit.InterruptConfig{"send": {}})),
	)
	if err != nil {
		t.Fatal(err)
	}

	th := a.NewThread()
	if th.ID() == "" {
		t.Fatal("NewThread must generate an ID")
	}

	var streamed strings.Builder
	var sawToolResult bool
	res, err := th.StreamChatCollect(ctx, "ping it", func(ev agentkit.Event) {
		if ev.Kind == agentkit.EventText {
			streamed.WriteString(ev.Text)
		}
		if ev.Kind == agentkit.EventToolResult && ev.Tool.Name == "ping" {
			sawToolResult = true
		}
	})
	if err != nil || res.Thread != th.ID() || res.Text() != "ponged" || streamed.String() != "ponged" || !sawToolResult {
		t.Fatalf("StreamChatCollect: err=%v thread=%q text=%q streamed=%q tool=%v", err, res.Thread, res.Text(), streamed.String(), sawToolResult)
	}

	// Second turn triggers approval; Reject cancels the tool call cleanly.
	res, err = th.Chat(ctx, "send mail")
	if err != nil || !res.Interrupted() || len(res.Approvals()) != 1 {
		t.Fatalf("expected 1 approval: err=%v reqs=%+v", err, res.Approvals())
	}
	res, err = th.Reject(ctx, res, "not allowed")
	if err != nil || res.Interrupted() || ranSend || res.Text() != "rejected ok" {
		t.Fatalf("Reject: err=%v interrupted=%v ranSend=%v text=%q", err, res.Interrupted(), ranSend, res.Text())
	}

	// Debug output recorded both model and tool calls.
	dbg := debugBuf.String()
	if !strings.Contains(dbg, "model fake:") || !strings.Contains(dbg, "tool ping(") || !strings.Contains(dbg, "INTERRUPT") {
		t.Fatalf("unexpected debug output:\n%s", dbg)
	}

	// Thread.State reads persisted snapshot.
	snap, err := th.State(ctx)
	if err != nil || snap.ThreadID != th.ID() {
		t.Fatalf("Thread.State: %v %+v", err, snap)
	}
}
