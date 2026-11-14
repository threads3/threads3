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

const mod = "github.com/threads3/framework/"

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

func TestCoreDoesNotImportCompositionLayers(t *testing.T) {
	out, err := exec.Command("go", "list", "-f", "{{.ImportPath}} {{join .Imports \" \"}}", mod+"...").Output()
	if err != nil {
		t.Skip("go list unavailable:", err)
	}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || under(fields[0], allowed) {
			continue
		}
		for _, imp := range fields[1:] {
			if strings.HasPrefix(imp, mod) && under(imp, layers) {
				t.Errorf("%s imports %s: core packages must not depend on composition layers", strings.TrimPrefix(fields[0], mod), strings.TrimPrefix(imp, mod))
			}
		}
	}
}
