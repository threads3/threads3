package govern

import (
	"os/exec"
	"strings"
	"testing"
)

// The middleware framework (runtime, middleware) must stay usable without
// the governance layer: neither may depend on this package.
func TestFrameworkDoesNotImportGovern(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", "../runtime", "../middleware").CombinedOutput()
	if err != nil {
		t.Fatalf("go list: %v\n%s", err, out)
	}
	for _, p := range strings.Fields(string(out)) {
		if p == "github.com/threads3/framework/govern" {
			t.Fatal("runtime or middleware imports govern")
		}
	}
}
