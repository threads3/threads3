package code

import (
	"os"
	"path/filepath"
	"testing"
)

func TestResolveSandboxTargetRejectsDotDotAfterMissingComponent(t *testing.T) {
	root := t.TempDir()
	sibling := filepath.Join(root, "sibling")
	if err := os.WriteFile(sibling, []byte("wrong"), 0o600); err != nil {
		t.Fatal(err)
	}
	// The spelling cannot be used by the kernel while "missing" does not exist,
	// even though lexical cleaning would select the existing sibling. Treating it
	// as the sibling would make sandbox policy reason about the wrong file.
	_, err := resolveSandboxTarget(root + string(os.PathSeparator) + "missing" + string(os.PathSeparator) + ".." + string(os.PathSeparator) + "sibling")
	if err == nil {
		t.Fatal("resolveSandboxTarget accepted dot-dot after a missing component")
	}
}
