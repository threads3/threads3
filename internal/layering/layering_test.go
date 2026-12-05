// Package layering pins the framework's dependency direction: core library
// packages stay strictly layered (schema → model → kernel → agentkit → deep)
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
			forbid: []string{"model", "tool", "kernel", "agent", "agentkit", "deep", "graph", "store", "flow"},
			why:    "schema is the dependency-free foundation",
		},
		{
			from:   []string{"model"},
			forbid: []string{"tool", "kernel", "agent", "agentkit", "deep", "graph", "flow"},
			why:    "model must stay below tool and execution layers",
		},
		{
			from:   []string{"log"},
			forbid: []string{"tool", "kernel", "agentkit", "deep", "graph", "store", "durable", "agent", "flow"},
			why:    "log is the foundation event log (schema + model only) the execution layers build on",
		},
		{
			from:   []string{"durable"},
			forbid: []string{"tool", "kernel", "agentkit", "deep", "graph", "store", "agent", "flow"},
			why:    "durable is the replay execution layer directly above log",
		},
		{
			from:   []string{"flow"},
			forbid: []string{"schema", "model", "tool", "kernel", "agentkit", "deep", "graph", "store", "agent", "ext", "integrations"},
			why:    "flow compiles typed state graphs directly onto durable/log and stays independent of kernel and agent layers",
		},
		{
			from:   []string{"session"},
			forbid: []string{"tool", "kernel", "agentkit", "deep", "graph", "store", "flow"},
			why:    "session is only the compatibility facade of log",
		},
		{
			from:   []string{"agent"},
			forbid: []string{"kernel", "agentkit", "deep", "graph", "store", "ext", "integrations", "flow"},
			why:    "agent is the durable conversational loop below deep and composition layers",
		},
		{
			from:   []string{"kv"},
			forbid: []string{"kernel", "agentkit", "agent", "deep", "graph", "flow", "durable", "log", "ext", "integrations"},
			why:    "kv is the independent long-term store layer and must not depend on execution or thread-log layers",
		},
		{
			from:   []string{"kernel"},
			forbid: []string{"agentkit", "deep", "graph", "flow"},
			why:    "kernel is layer 1 and must not depend on higher layers",
		},
		{
			from:   []string{"agentkit"},
			forbid: []string{"deep", "graph"},
			why:    "agentkit is layer 2 and must not depend on layer 3 or graph",
		},
		{
			from:   []string{"ext"},
			forbid: []string{"deep", "graph"},
			why:    "ext assembles agentkit capabilities; deep consumes it (deep.WithExtensions)",
		},
		{
			from:   []string{"deep"},
			forbid: []string{"graph"},
			why:    "deep is layer 3 and must not depend on graph",
		},
		{
			from:   []string{"graph"},
			forbid: []string{"deep"},
			why:    "graph must not depend on deep",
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
	for _, pkg := range []string{"kernel", "agentkit", "agentkit/prebuilt", "deep", "tool", "model"} {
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
