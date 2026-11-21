package deep_test

import (
	"context"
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
