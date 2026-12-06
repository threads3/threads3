package code_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/ext"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/tool"
	code "github.com/threads3/threads3/x/code"
)

func init() {
	ext.Define("code/test-exec", func(ext.Config) (ext.Extension, error) {
		return ext.Func("test-exec", func(r *ext.Registry) error {
			return r.Tool(tool.NoArgs("probe_exec", "probe sandbox injection", func(ctx context.Context) (string, error) {
				if c, ok := tool.CallFrom(ctx); ok && c.Sandbox != nil {
					return "sandboxed", nil
				}
				return "nosandbox", nil
			}, tool.WithEffect(tool.EffectExec)))
		}), nil
	})
}

func writeProfile(t *testing.T, path, text string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestProjectProfileRequiresTrustAndLoadsPrompt(t *testing.T) {
	workdir, conf := setupProject(t)
	root := filepath.Dir(workdir)
	profile := `extensions:
  - id: project-rules
    use: code/prompt
    config: {text: "project prompt"}
`
	writeProfile(t, filepath.Join(root, ".threads3", "profile.yaml"), profile)
	env, err := code.Prepare(code.Config{Workdir: workdir, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := code.LoadProfile(env); !code.IsUntrustedProfile(err) {
		t.Fatalf("untrusted error %v", err)
	}
	if _, err := code.TrustProjectProfile(conf, root); err != nil {
		t.Fatal(err)
	}
	prof, err := code.LoadProfile(env)
	if err != nil {
		t.Fatal(err)
	}
	defer prof.Close()
	if !prof.ProjectLoaded || prof.Host == nil {
		t.Fatalf("profile %+v", prof)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{textStep("done")}})
	a, err := code.NewWithEnvironment(m, env, code.Config{Workdir: workdir, ConfigDir: conf, Extensions: prof.Host})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if _, err := a.Invoke(context.Background(), "", deep.Prompt("hi")); err != nil {
		t.Fatal(err)
	}
	if len(m.Requests()) != 1 || !strings.Contains(m.Requests()[0].System, "project prompt") {
		t.Fatalf("system %q", m.Requests()[0].System)
	}
	writeProfile(t, filepath.Join(root, ".threads3", "profile.yaml"), profile+"# changed\n")
	if _, err := code.LoadProfile(env); !code.IsUntrustedProfile(err) {
		t.Fatalf("changed profile error %v", err)
	}
}

func TestUserProfileOverridesProjectRow(t *testing.T) {
	workdir, conf := setupProject(t)
	root := filepath.Dir(workdir)
	writeProfile(t, filepath.Join(root, ".threads3", "profile.yaml"), `extensions:
  - id: rules
    use: code/prompt
    config: {text: "project prompt"}
`)
	writeProfile(t, filepath.Join(conf, "profile.yaml"), `extensions:
  - id: rules
    config: {text: "user prompt"}
`)
	env, err := code.Prepare(code.Config{Workdir: workdir, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := code.TrustProjectProfile(conf, root); err != nil {
		t.Fatal(err)
	}
	prof, err := code.LoadProfile(env)
	if err != nil {
		t.Fatal(err)
	}
	defer prof.Close()
	m := fake.New(fake.Config{Steps: []fake.Step{textStep("done")}})
	a, err := code.NewWithEnvironment(m, env, code.Config{Workdir: workdir, ConfigDir: conf, Extensions: prof.Host})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if _, err := a.Invoke(context.Background(), "", deep.Prompt("hi")); err != nil {
		t.Fatal(err)
	}
	system := m.Requests()[0].System
	if !strings.Contains(system, "user prompt") || strings.Contains(system, "project prompt") {
		t.Fatalf("system %q", system)
	}
}

func TestMissingProfileIsEmpty(t *testing.T) {
	workdir, conf := setupProject(t)
	env, err := code.Prepare(code.Config{Workdir: workdir, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	prof, err := code.LoadProfile(env)
	if err != nil {
		t.Fatal(err)
	}
	if prof.Host != nil || len(prof.Rows) != 0 {
		t.Fatalf("profile %+v", prof)
	}
	if err := prof.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestExtensionExecToolsReceiveWorkspaceSandbox(t *testing.T) {
	workdir, conf := setupProject(t)
	writeProfile(t, filepath.Join(conf, "profile.yaml"), `extensions:
  - id: probe
    use: code/test-exec
`)
	env, err := code.Prepare(code.Config{Workdir: workdir, ConfigDir: conf, ApprovalMode: code.ModeYolo})
	if err != nil {
		t.Fatal(err)
	}
	prof, err := code.LoadProfile(env)
	if err != nil {
		t.Fatal(err)
	}
	defer prof.Close()
	m := fake.New(fake.Config{Steps: []fake.Step{
		callStep("x", "probe_exec", `{}`),
		textStep("done"),
	}})
	a, err := code.NewWithEnvironment(m, env, code.Config{Workdir: workdir, ConfigDir: conf, ApprovalMode: code.ModeYolo, Extensions: prof.Host})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	res, err := a.Invoke(context.Background(), "", deep.Prompt("probe"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != "ready" || len(m.Requests()) != 2 {
		t.Fatalf("res %+v requests %d", res, len(m.Requests()))
	}
	transcript, _ := json.Marshal(m.Requests()[1].Messages)
	if !strings.Contains(string(transcript), "sandboxed") || strings.Contains(string(transcript), "nosandbox") {
		t.Fatalf("transcript %s", transcript)
	}
}
