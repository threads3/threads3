package deep_test

import (
	"context"
	"strings"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/integrations/model/provider"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/tool"
)

func TestNewConfigBuildsConfiguredAgent(t *testing.T) {
	echo := tool.ReadOnly("echo", "echo input", func(context.Context, struct{}) (string, error) { return "echoed", nil })
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("e", "echo", `{}`),
		text("configured done"),
	}})
	generalPurpose := false
	a, err := deep.NewConfig(deep.Config{
		Name:         "configured",
		SystemPrompt: "Configured system prompt.",
		Model:        m,
		Tools:        []tool.Tool{echo},
		SubAgents:    deep.SubAgentsConfig{GeneralPurpose: &generalPurpose},
		Approval:     deep.ApprovalConfig{InterruptOn: []string{"echo"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "config-smoke", agentkit.Prompt("go"))
	if err != nil || !res.Interrupted() {
		t.Fatalf("approval pause: %v %+v", err, res)
	}
	res, err = a.Invoke(ctx, "config-smoke", agentkit.ApproveAll(res))
	if err != nil || res.Text() != "configured done" {
		t.Fatalf("resume: %v %q", err, res.Text())
	}
	if len(m.Requests()) == 0 || !strings.Contains(m.Requests()[0].System, "Configured system prompt.") {
		t.Fatalf("configured system prompt missing")
	}
}

func TestOpenConfigUsesRegisteredProvider(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{text("open config")}})
	provider.Register("configtest", func(func(string) string, string) (model.Model, error) { return m, nil })
	defer provider.Register("configtest", nil)
	a, err := deep.OpenConfig("configtest:test-model", deep.Config{
		SubAgents: deep.SubAgentsConfig{GeneralPurpose: new(bool)},
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Run(ctx, "go")
	if err != nil || res != "open config" {
		t.Fatalf("%q %v", res, err)
	}
}

func TestNewConfigRequiresModel(t *testing.T) {
	if _, err := deep.NewConfig(deep.Config{}); err == nil {
		t.Fatal("nil model accepted")
	}
}
