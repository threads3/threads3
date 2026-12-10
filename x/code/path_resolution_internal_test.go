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

func TestSandboxSpellingVisibleRejectsOutsideAliasChain(t *testing.T) {
	root := t.TempDir()
	workspace := filepath.Join(root, "workspace")
	target := filepath.Join(workspace, "target")
	if err := os.MkdirAll(target, 0o755); err != nil {
		t.Fatal(err)
	}
	outsideAlias := filepath.Join(root, "outside-alias")
	if err := os.Symlink(workspace, outsideAlias); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(workspace, "cache-link")
	if err := os.Symlink(filepath.Join(outsideAlias, "target"), link); err != nil {
		t.Fatal(err)
	}
	if sandboxSpellingVisible(link, workspace, nil) {
		t.Fatal("workspace spelling through an outside alias considered visible")
	}
}

func TestSandboxSpellingVisibleAcceptsWorkspaceInternalChain(t *testing.T) {
	root := t.TempDir()
	workspace := filepath.Join(root, "workspace")
	target := filepath.Join(workspace, "target")
	if err := os.MkdirAll(target, 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(workspace, "cache-link")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	if !sandboxSpellingVisible(filepath.Join(link, "pkg", "mod"), workspace, nil) {
		t.Fatal("workspace-internal symlink chain not considered visible")
	}
}

func TestSandboxSpellingVisibleAcceptsRelativeDotDotLink(t *testing.T) {
	root := t.TempDir()
	workspace := filepath.Join(root, "workspace")
	target := filepath.Join(workspace, "target")
	linkDir := filepath.Join(workspace, "links")
	if err := os.MkdirAll(target, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(linkDir, 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(linkDir, "cache-link")
	if err := os.Symlink(filepath.Join("..", "target"), link); err != nil {
		t.Fatal(err)
	}
	if !sandboxSpellingVisible(filepath.Join(link, "pkg", "mod"), workspace, nil) {
		t.Fatal("workspace-internal relative dot-dot symlink chain not considered visible")
	}
}
