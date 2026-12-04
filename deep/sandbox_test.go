package deep_test

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/sandbox"
)

// localProvider gives every key its own directory with a local shell.
type localProvider struct {
	t      *testing.T
	mu     sync.Mutex
	opened []string
	boxes  map[string]deep.Sandbox
}

func (p *localProvider) Open(_ context.Context, key string) (deep.Sandbox, bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if sb, ok := p.boxes[key]; ok {
		return sb, false, nil
	}
	if p.boxes == nil {
		p.boxes = map[string]deep.Sandbox{}
	}
	sb := deep.LocalShellBackend(p.t.TempDir(), sandbox.Spec{}).(deep.Sandbox)
	p.boxes[key] = sb
	p.opened = append(p.opened, key)
	return sb, true, nil
}

func (p *localProvider) Close(context.Context, string) error { return nil }

func TestSandboxBackendSeedsScopesAndMasksSecrets(t *testing.T) {
	if !sandbox.Default().Available() {
		t.Skip("exec sandbox unavailable")
	}
	p := &localProvider{t: t}
	sbx := deep.SandboxBackend(deep.SandboxConfig{Provider: p, Seed: map[string][]byte{"/data/in.txt": []byte("input")},
		Secrets: map[string]string{"API_TOKEN": "s3cr3t-value"}})
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("x1", "execute", `{"command":"cat data/in.txt; echo \" $API_TOKEN\" > out.txt; cat out.txt"}`),
		text("done"),
		text("other thread"),
	}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithBackend(sbx))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	res, err := a.Invoke(ctx, "t1", agentkit.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	out := toolText(res, "x1")
	if !strings.Contains(out, "input") || strings.Contains(out, "s3cr3t-value") || !strings.Contains(out, "[secret:API_TOKEN]") {
		t.Fatalf("execute output: %q", out)
	}
	if _, err := a.Invoke(ctx, "t2", agentkit.Prompt("hi")); err != nil {
		t.Fatal(err)
	}
	// thread scope: t1's sandbox was seeded; a second thread gets its own
	// only when it touches a file (t2 did not)
	if len(p.opened) != 1 || p.opened[0] != "thread:t1" {
		t.Fatalf("opened %v", p.opened)
	}
	files, err := deep.Download(ctx, p.boxes["thread:t1"], "/")
	if err != nil || string(files["/data/in.txt"]) != "input" || !strings.Contains(string(files["/out.txt"]), "s3cr3t-value") {
		t.Fatalf("artifacts %v %v", files, err)
	}
}
