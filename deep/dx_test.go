package deep_test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/tool"
)

func TestDeepSinglePackageDX(t *testing.T) {
	type deployIn struct {
		Env string `json:"env" desc:"Target environment"`
	}
	deploy := tool.External("deploy", "Deploy release", func(_ context.Context, in deployIn) (string, error) {
		return "deployed " + in.Env, nil
	})
	m := fake.Script(
		fake.Call("deploy", deployIn{Env: "staging"}),
		fake.Reply("Staging is live."),
	)
	a, err := deep.New(m,
		deep.InMemory(),
		deep.WithTools(deploy),
		deep.WithInterruptOn("deploy"),
		deep.WithModelLog(deep.NewModelLog(10)),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()

	ctx := context.Background()
	res, err := a.Chat(ctx, "rel-1", "deploy staging")
	if err != nil {
		t.Fatal(err)
	}
	if !res.Interrupted() {
		t.Fatal("expected approval interrupt")
	}
	reqs := deep.Requests(res)
	if len(reqs) != 1 {
		t.Fatalf("requests = %+v", reqs)
	}

	var toolDone *deep.ToolEvent
	var text strings.Builder
	for ev, err := range a.Stream(ctx, "rel-1", deep.ApproveAll(res)) {
		if err != nil {
			t.Fatal(err)
		}
		switch ev.Kind {
		case deep.EventToolResult:
			toolDone = ev.Tool
		case deep.EventText:
			text.WriteString(ev.Text)
		}
	}
	if toolDone == nil || toolDone.Name != "deploy" || toolDone.Output != "deployed staging" {
		t.Fatalf("toolDone = %+v", toolDone)
	}
	if text.String() != "Staging is live." {
		t.Fatalf("text = %q", text.String())
	}
}

func TestDeepOpenWithDebugAndThread(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tenant-key" {
			t.Errorf("unexpected auth header: %q", r.Header.Get("Authorization"))
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi tenant\"}}]}\n\n" +
			"data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n" +
			"data: [DONE]\n\n"))
	}))
	defer srv.Close()

	var dbg bytes.Buffer
	a, err := deep.OpenWith("openai:gpt-5", deep.ProviderOptions{
		APIKey:     "tenant-key",
		BaseURL:    srv.URL,
		HTTPClient: srv.Client(),
	}, deep.InMemory(), deep.WithDebug(&dbg))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()

	th := a.Thread("tenant-1")
	res, err := th.StreamChatCollect(context.Background(), "hello", nil)
	if err != nil || res.Text() != "hi tenant" || res.Thread != "tenant-1" {
		t.Fatalf("OpenWith result: err=%v text=%q thread=%q", err, res.Text(), res.Thread)
	}
	if !strings.Contains(dbg.String(), "model openai:gpt-5") {
		t.Fatalf("debug output missing model line: %s", dbg.String())
	}
}
