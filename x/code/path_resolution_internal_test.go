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

func TestResolveSandboxTargetRejectsDanglingRelativeLink(t *testing.T) {
	root := t.TempDir()
	realDir := filepath.Join(root, "real", "dir")
	if err := os.MkdirAll(realDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join("..", "missing-target"), filepath.Join(realDir, "cache-link")); err != nil {
		t.Fatal(err)
	}
	outerLink := filepath.Join(root, "outer-link")
	if err := os.Symlink(realDir, outerLink); err != nil {
		t.Fatal(err)
	}
	// A dangling link is not a creation point even when its target would be
	// workspace storage after creation. The conservative resolution rejects it
	// so cache policy can use scratch rather than guessing future kernel state.
	if _, err := resolveSandboxTarget(filepath.Join(outerLink, "cache-link")); err == nil {
		t.Fatal("resolveSandboxTarget accepted a dangling relative symlink")
	}
}
