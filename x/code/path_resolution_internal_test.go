package code

import (
	"os"
	"path/filepath"
	"runtime"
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
	if runtime.GOOS != "linux" {
		t.Skip("mount-namespace spelling checks are Linux-specific")
	}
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
	if runtime.GOOS != "linux" {
		t.Skip("mount-namespace spelling checks are Linux-specific")
	}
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

func TestSandboxSpellingVisibleRejectsDotDotAcrossUnmountedAlias(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("mount-namespace spelling checks are Linux-specific")
	}
	root := t.TempDir()
	workspace := filepath.Join(root, "workspace")
	target := filepath.Join(workspace, "target")
	if err := os.MkdirAll(target, 0o755); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(root, "outside")
	outsideThrough := filepath.Join(outside, "through")
	if err := os.MkdirAll(outsideThrough, 0o755); err != nil {
		t.Fatal(err)
	}
	// The final kernel-resolved file is inside the workspace, but reaching it
	// traverses outside/target, which bubblewrap does not mount. Accepting the
	// canonical destination alone would therefore make the cache unusable.
	if err := os.Symlink(target, filepath.Join(outside, "target")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideThrough, filepath.Join(workspace, "hop")); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(workspace, "cache-link")
	if err := os.Symlink("hop"+string(os.PathSeparator)+".."+string(os.PathSeparator)+"target", link); err != nil {
		t.Fatal(err)
	}
	resolved, err := filepath.EvalSymlinks(link)
	if err != nil {
		t.Fatal(err)
	}
	if resolved != target {
		t.Fatalf("test setup resolved to %q, want %q", resolved, target)
	}
	if sandboxSpellingVisible(filepath.Join(link, "pkg", "mod"), workspace, nil) {
		t.Fatal("dot-dot spelling through an unmounted outside alias considered visible")
	}
}

func TestSandboxSpellingVisibleAcceptsContainedDotDotLink(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("mount-namespace spelling checks are Linux-specific")
	}
	root := t.TempDir()
	workspace := filepath.Join(root, "workspace")
	settingsParent := filepath.Join(workspace, "settings-parent")
	settingsDir := filepath.Join(settingsParent, "dir")
	if err := os.MkdirAll(settingsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	settings := filepath.Join(settingsParent, "go-env")
	if err := os.WriteFile(settings, []byte("GOPROXY=off\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(settingsDir, filepath.Join(workspace, "settings-link")); err != nil {
		t.Fatal(err)
	}
	spelling := workspace + string(os.PathSeparator) + "settings-link" + string(os.PathSeparator) + ".." + string(os.PathSeparator) + "go-env"
	resolved, err := filepath.EvalSymlinks(spelling)
	if err != nil {
		t.Fatal(err)
	}
	if resolved != settings {
		t.Fatalf("test setup resolved to %q, want %q", resolved, settings)
	}
	if !sandboxSpellingVisible(spelling, workspace, nil) {
		t.Fatal("workspace-contained dot-dot symlink spelling not considered visible")
	}
}

func TestSandboxSpellingVisibleAcceptsNestedDotDotLink(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("mount-namespace spelling checks are Linux-specific")
	}
	root := t.TempDir()
	workspace := filepath.Join(root, "workspace")
	parent := filepath.Join(workspace, "parent")
	if err := os.MkdirAll(filepath.Join(parent, "dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(workspace, "xdg", "go"), 0o755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(workspace, "xdg", "go", "env")
	if err := os.WriteFile(file, []byte("GOPROXY=off\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(parent, "dir"), filepath.Join(workspace, "link")); err != nil {
		t.Fatal(err)
	}
	spelling := workspace + string(os.PathSeparator) + "link" + string(os.PathSeparator) + ".." + string(os.PathSeparator) + ".." + string(os.PathSeparator) + "xdg" + string(os.PathSeparator) + "go" + string(os.PathSeparator) + "env"
	if !sandboxSpellingVisible(spelling, workspace, nil) {
		t.Fatal("nested workspace-contained dot-dot spelling not considered visible")
	}
}

func TestGoUserSettingsUseLexicalDefaultDotDotSpelling(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("mount-namespace spelling checks are Linux-specific")
	}
	root := t.TempDir()
	workspace := filepath.Join(root, "workspace")
	base := filepath.Join(workspace, "a")
	parent := filepath.Join(base, "parent")
	if err := os.MkdirAll(filepath.Join(parent, "dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(base, "xdg", "go"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(parent, "xdg", "go"), 0o755); err != nil {
		t.Fatal(err)
	}
	// filepath.Join cleans a/link/../xdg to a/xdg, while the kernel resolves
	// it through the symlink to a/parent/xdg. The go command uses the lexical
	// default spelling, so the agent must read the lexical file as well.
	if err := os.WriteFile(filepath.Join(base, "xdg", "go", "env"), []byte("GOPROXY=lexical\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(parent, "xdg", "go", "env"), []byte("GOPROXY=kernel\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(parent, "dir"), filepath.Join(base, "link")); err != nil {
		t.Fatal(err)
	}
	spelling := base + string(os.PathSeparator) + "link" + string(os.PathSeparator) + ".." + string(os.PathSeparator) + "xdg"
	t.Setenv("XDG_CONFIG_HOME", spelling)
	t.Setenv("GOENV", "")
	settings, _, unknown := goUserSettings(os.Getenv, func(path string) goStorageAccess {
		canonical, readable := sandboxReadResolution(path, workspace, nil)
		writeCanonical, writable := sandboxWriteResolution(path, workspace, nil)
		if canonical == "" {
			canonical = writeCanonical
		}
		return goStorageAccess{canonical: canonical, readable: readable, writable: writable, spellingVisible: sandboxSpellingVisible(path, workspace, nil)}
	})
	if unknown {
		t.Fatal("settings unexpectedly unknown")
	}
	if settings["GOPROXY"] != "lexical" {
		t.Fatalf("settings %v, want lexical default GOPROXY", settings)
	}
}

func TestGoModuleStorageDecisionUsesLexicalDerivedCache(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("mount-namespace spelling checks are Linux-specific")
	}
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(t.TempDir(), "missing-config"))
	home := "/w/link/../home"
	lexicalModcache := filepath.Join(home, "go", "pkg", "mod")
	values := map[string]string{
		"HOME":       home,
		"GOENV":      "",
		"GOPATH":     "",
		"GOMODCACHE": "",
		"GOPROXY":    "https://proxy.example.test",
	}
	getenv := func(key string) string { return values[key] }
	access := func(path string) goStorageAccess {
		if path == lexicalModcache {
			return goStorageAccess{canonical: path, readable: true, writable: true, spellingVisible: true}
		}
		return goStorageAccess{canonical: path, readable: true, writable: false, spellingVisible: true}
	}
	decision := goModuleStorageDecision(getenv, access)
	if decision.redirectModuleCache {
		t.Fatalf("lexical derived cache %q is writable, but decision redirects to scratch", lexicalModcache)
	}
}
