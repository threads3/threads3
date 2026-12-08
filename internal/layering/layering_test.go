// Package layering pins the framework's dependency direction: core library
// packages stay strictly layered (schema → model/tool → log → durable → agent → deep)
// and never import runnable examples (cookbook) or optional heavy runtimes.
package layering

import (
	"os/exec"
	"strings"
	"testing"
)

const mod = "github.com/threads3/threads3/"

// non-library example packages that library packages must never import
var (
	layers  = []string{"cookbook"}
	allowed = []string{"cookbook"}
)

func under(pkg string, roots []string) bool {
	rel := strings.TrimPrefix(pkg, mod)
	for _, r := range roots {
		if rel == r || strings.HasPrefix(rel, r+"/") {
			return true
		}
	}
	return false
}

func moduleImports(t *testing.T) map[string][]string {
	t.Helper()
	out, err := exec.Command("go", "list", "-f", "{{.ImportPath}} {{join .Imports \" \"}}", mod+"...").Output()
	if err != nil {
		t.Skip("go list unavailable:", err)
	}
	res := map[string][]string{}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		res[fields[0]] = fields[1:]
	}
	return res
}

func TestCoreDoesNotImportCompositionLayers(t *testing.T) {
	for pkg, imports := range moduleImports(t) {
		if under(pkg, allowed) {
			continue
		}
		for _, imp := range imports {
			if strings.HasPrefix(imp, mod) && under(imp, layers) {
				t.Errorf("%s imports %s: core packages must not depend on composition layers", strings.TrimPrefix(pkg, mod), strings.TrimPrefix(imp, mod))
			}
		}
	}
}

func TestCoreLayerBoundaries(t *testing.T) {
	rules := []struct {
		from   []string
		forbid []string
		why    string
	}{
		{
			from:   []string{"schema"},
			forbid: []string{"model", "tool", "log", "durable", "agent", "team", "deep", "store", "flow", "kv", "ext", "integrations"},
			why:    "schema is the dependency-free foundation",
		},
		{
			from:   []string{"model"},
			forbid: []string{"tool", "log", "durable", "agent", "team", "deep", "store", "flow", "kv", "ext", "integrations"},
			why:    "model must stay below tool and execution layers",
		},
		{
			from:   []string{"log"},
			forbid: []string{"tool", "durable", "agent", "team", "deep", "store", "flow", "kv", "ext", "integrations"},
			why:    "log is the foundation event log (schema + model only) the execution layers build on",
		},
		{
			from:   []string{"durable"},
			forbid: []string{"tool", "agent", "team", "deep", "store", "flow", "kv", "ext", "integrations"},
			why:    "durable is the replay execution layer directly above log",
		},
		{
			from:   []string{"flow"},
			forbid: []string{"schema", "model", "tool", "agent", "deep", "store", "kv", "ext", "integrations"},
			why:    "flow compiles typed state graphs directly onto durable/log and stays independent of agent layers",
		},
		{
			from:   []string{"session"},
			forbid: []string{"tool", "durable", "agent", "team", "deep", "store", "flow", "kv", "ext", "integrations"},
			why:    "session is only the compatibility facade of log",
		},
		{
			from:   []string{"netguard"},
			forbid: []string{"schema", "model", "tool", "log", "durable", "agent", "team", "deep", "store", "flow", "kv", "ext", "integrations"},
			why:    "netguard is the dependency-free network enforcement primitive",
		},
		{
			from:   []string{"vault"},
			forbid: []string{"model", "tool", "log", "durable", "agent", "team", "deep", "store", "flow", "kv", "ext", "integrations"},
			why:    "vault is the low-level secret reference primitive",
		},
		{
			from:   []string{"security"},
			forbid: []string{"team", "deep", "store", "flow", "ext", "integrations", "x/serve", "x/code"},
			why:    "security composes agent guardrails and stays below presets and adapters",
		},
		{
			from:   []string{"agent"},
			forbid: []string{"team", "deep", "store", "ext", "integrations", "flow"},
			why:    "agent is the durable conversational loop below deep and composition layers",
		},
		{
			from:   []string{"kv"},
			forbid: []string{"agent", "deep", "flow", "durable", "log", "ext", "integrations"},
			why:    "kv is the independent long-term store layer and must not depend on execution or thread-log layers",
		},
		{
			from:   []string{"ext"},
			forbid: []string{"deep", "flow", "store", "integrations"},
			why:    "ext assembles agent capabilities; deep consumes it (deep.WithExtensions)",
		},
		{
			from:   []string{"assets"},
			forbid: []string{"team", "deep", "store", "flow", "ext", "integrations", "x/serve", "x/code"},
			why:    "assets versions agent inputs over database/sql/git and may adapt the agent log, but stays below presets, storage drivers and service adapters",
		},
		{
			from:   []string{"team"},
			forbid: []string{"deep", "store", "flow", "ext", "integrations"},
			why:    "team composes durable agents and stays independent of higher presets and integrations",
		},
		{
			from:   []string{"evals"},
			forbid: []string{"team", "deep", "store", "flow", "ext", "integrations", "x/serve", "x/code"},
			why:    "evals composes model/agent primitives and stays independent of presets, storage drivers and adapters",
		},
		{
			from:   []string{"improve"},
			forbid: []string{"team", "deep", "store", "flow", "ext", "integrations", "x/serve", "x/code"},
			why:    "improve composes evals and assets over durable/log and stays independent of presets, storage drivers and adapters",
		},
		{
			from:   []string{"x/rag"},
			forbid: []string{"agent", "team", "deep", "store", "flow", "ext", "integrations", "x/serve", "x/code"},
			why:    "rag components are portable capability contracts over tool/durable/kv and stay independent of agents, presets and integrations",
		},
		{
			from:   []string{"x/serve"},
			forbid: []string{"deep", "integrations"},
			why:    "serve is a protocol composition layer over agent/durable/log and stays independent of deep presets",
		},
		{
			from:   []string{"x/code", "x/code/tui"},
			forbid: []string{"flow", "store", "integrations", "x/serve"},
			why:    "code is a terminal composition layer over deep and stays independent of workflows, storage drivers and service adapters",
		},
	}
	pkgs := moduleImports(t)
	for pkg, imports := range pkgs {
		for _, r := range rules {
			if !under(pkg, r.from) {
				continue
			}
			for _, imp := range imports {
				if strings.HasPrefix(imp, mod) && under(imp, r.forbid) {
					t.Errorf("%s imports %s (%s)", strings.TrimPrefix(pkg, mod), strings.TrimPrefix(imp, mod), r.why)
				}
			}
		}
	}
}

// TestHeavyRuntimesAreOptIn keeps the interpreter runtime (QuickJS on
// wazero, ~4.5 MB) out of programs that only build agents: it is linked
// through deep/interpreter or the engine's js_eval, never by the layers.
func TestHeavyRuntimesAreOptIn(t *testing.T) {
	heavy := []string{"github.com/tetratelabs/wazero", "github.com/fastschema/qjs"}
	for _, pkg := range []string{"deep", "tool", "model"} {
		out, err := exec.Command("go", "list", "-deps", mod+pkg).Output()
		if err != nil {
			t.Skip("go list unavailable:", err)
		}
		for _, dep := range strings.Fields(string(out)) {
			for _, h := range heavy {
				if dep == h || strings.HasPrefix(dep, h+"/") {
					t.Errorf("%s links %s: keep it behind an opt-in package", pkg, dep)
					break
				}
			}
		}
	}
}

// TestMainModuleHasNoSQLite keeps modernc.org/sqlite out of the main
// framework module (SQLite adapters live in independent sub-modules).
func TestMainModuleHasNoSQLite(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", mod+"...").Output()
	if err != nil {
		t.Skip("go list unavailable:", err)
	}
	for _, dep := range strings.Fields(string(out)) {
		if strings.HasPrefix(dep, "modernc.org/") {
			t.Errorf("main framework module links %s: keep SQLite in sub-modules", dep)
		}
	}
}
