// Package layering pins the framework's dependency direction: the library
// packages never import the composition layers built on them (presets,
// research, evals, serveapp, serve, cmd), so products and reference apps
// cannot pull their needs back into the core.
package layering

import (
	"os/exec"
	"strings"
	"testing"
)

const mod = "github.com/threads3/threads3/"

// composition layers and the packages allowed to import them
var (
	layers = []string{"presets", "research", "evals", "serveapp", "serve", "cmd"}
	// importers that are themselves composition layers or examples
	allowed = []string{"presets", "research", "evals", "serveapp", "serve", "cmd", "cookbook"}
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
			forbid: []string{"model", "tool", "kernel", "agentkit", "deep", "graph", "runtime", "middleware", "govern", "server", "local", "store"},
			why:    "schema is the dependency-free foundation",
		},
		{
			from:   []string{"model"},
			forbid: []string{"tool", "kernel", "agentkit", "deep", "graph", "runtime", "middleware", "govern", "server", "local"},
			why:    "model must stay below tool and execution layers",
		},
		{
			from:   []string{"kernel"},
			forbid: []string{"agentkit", "deep", "graph", "runtime", "middleware", "govern", "server", "local"},
			why:    "kernel is layer 1 and must not depend on higher layers",
		},
		{
			from:   []string{"agentkit"},
			forbid: []string{"deep", "graph", "runtime", "middleware", "govern", "server", "local"},
			why:    "agentkit is layer 2 and must not depend on layer 3 or engine layers",
		},
		{
			from:   []string{"deep"},
			forbid: []string{"graph", "runtime", "middleware", "govern", "server", "local"},
			why:    "deep is layer 3 and must not depend on engine/host layers",
		},
		{
			from:   []string{"graph"},
			forbid: []string{"deep", "runtime", "middleware", "govern", "server", "local"},
			why:    "graph must not import runtime or host layers",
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
