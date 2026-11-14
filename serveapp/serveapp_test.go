package serveapp

import (
	"errors"
	"flag"
	"github.com/threads3/framework/agent"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestValidateListenAddr(t *testing.T) {
	for _, addr := range []string{"127.0.0.1:7433", "localhost:7433", ":7433", "[::1]:7433"} {
		if err := ValidateListenAddr(addr, false); err != nil {
			t.Errorf("loopback %q rejected: %v", addr, err)
		}
	}
	if err := ValidateListenAddr("0.0.0.0:7433", false); err == nil {
		t.Error("non-loopback accepted without allowRemote")
	}
	if err := ValidateListenAddr("0.0.0.0:7433", true); err != nil {
		t.Errorf("allowRemote rejected: %v", err)
	}
}

func TestLoadOrCreateToken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sub", "server.token")
	tok, err := LoadOrCreateToken(path)
	if err != nil || len(tok) != 64 {
		t.Fatalf("create: %v %q", err, tok)
	}
	if fi, _ := os.Stat(path); fi.Mode().Perm() != 0o600 {
		t.Fatalf("mode %o", fi.Mode().Perm())
	}
	if again, err := LoadOrCreateToken(path); err != nil || again != tok {
		t.Fatalf("reload: %v", err)
	}
}

// A hook error aborts startup after the environment is built: the hook
// sees a populated Env, extra flags are parsed, and the error surfaces.
func TestMainHookAbortsStartup(t *testing.T) {
	t.Setenv("OPENAI_API_KEY", "x")
	t.Setenv("THREADS3_CONFIG_DIR", t.TempDir())
	ws := t.TempDir()
	var extra string
	boom := errors.New("hook boom")
	var seen *Env
	err := Main([]string{"-w", ws, "--addr", "127.0.0.1:0", "--provider", "openai",
		"--base-url", "http://127.0.0.1:1/v1", "-m", "m", "--mine", "val"},
		func(fs *flag.FlagSet) { fs.StringVar(&extra, "mine", "", "") },
		func(env *Env) error {
			seen = env
			return boom
		})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	if extra != "val" {
		t.Errorf("extra flag = %q", extra)
	}
	if seen == nil || seen.Client == nil || seen.Server == nil || seen.Triggers == nil || seen.Model == nil ||
		seen.Store != "sqlite" || seen.StateDir != filepath.Join(ws, ".threads3") ||
		!strings.Contains(seen.ModelLabel, "m") || seen.Server.Token == "" || seen.Server.Agents["coding"].Name == "" {
		t.Fatalf("env = %+v", seen)
	}
	// the engine was closed: the state lock is free again
	if _, err := os.Stat(filepath.Join(ws, ".threads3", "LOCK")); err != nil {
		t.Fatalf("state dir missing: %v", err)
	}
}

func TestLoadModelCatalog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.json")
	os.WriteFile(path, []byte(`[
	  {"name":"nemo","provider":"openrouter","model":"nvidia/x:free","label":"Nemo (free)","pricing":{"input_per_mtok":0,"output_per_mtok":0,"cache_read_per_mtok":0}},
	  {"name":"eyes","provider":"openrouter","model":"vision/y","vision":true},
	  {"name":"noKey","provider":"anthropic","model":"claude-x"}
	]`), 0o600)
	env := map[string]string{"OPENROUTER_API_KEY": "k"}
	models, infos, warns, err := LoadModelCatalog(path, func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	if len(models) != 2 || models["nemo"] == nil || len(infos) != 2 ||
		infos[0].Label != "Nemo (free)" || infos[0].Model != "nvidia/x:free" || infos[0].Vision || !infos[1].Vision {
		t.Fatalf("models=%v infos=%+v", models, infos)
	}
	if infos[0].Pricing == nil || *infos[0].Pricing != (Pricing{}) || infos[1].Pricing != nil {
		t.Fatalf("pricing: %+v %+v", infos[0].Pricing, infos[1].Pricing)
	}
	if len(warns) != 1 || !strings.Contains(warns[0], "noKey") {
		t.Fatalf("warnings = %v", warns)
	}
	for _, bad := range []string{`[{"name":"default","provider":"openai","model":"m"}]`,
		`[{"name":"a","provider":"openai","model":"m"},{"name":"a","provider":"openai","model":"m"}]`, `{`} {
		os.WriteFile(path, []byte(bad), 0o600)
		if _, _, _, err := LoadModelCatalog(path, func(string) string { return "k" }); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}

func TestA2AAgentChoice(t *testing.T) {
	coding, other := agent.Definition{Name: "coding"}, agent.Definition{Name: "support"}
	if d, name, desc, err := a2aAgent(map[string]agent.Definition{"coding": coding, "support": other}, A2AOptions{}); err != nil || d.Name != "coding" || name != "threads3 coding agent" || desc == "" {
		t.Fatalf("default: %v %q %q", err, name, desc)
	}
	if d, name, _, err := a2aAgent(map[string]agent.Definition{"support": other}, A2AOptions{}); err != nil || d.Name != "support" || name != "support" {
		t.Fatalf("only agent: %v %q", err, name)
	}
	if d, name, desc, _ := a2aAgent(map[string]agent.Definition{"coding": coding, "support": other}, A2AOptions{Agent: "support", Name: "Help", Description: "d"}); d.Name != "support" || name != "Help" || desc != "d" {
		t.Fatalf("explicit: %q %q", name, desc)
	}
	if _, _, _, err := a2aAgent(map[string]agent.Definition{"a": other, "b": other}, A2AOptions{}); err == nil {
		t.Fatal("ambiguous choice accepted")
	}
}
