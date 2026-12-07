package assets

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
)

func testAsset(kind, name, data string) Asset {
	return Asset{Kind: kind, Name: name, MediaType: "text/plain", Data: []byte(data), Metadata: map[string]string{"m": "1"}}
}

func TestMemoryStoreVersionsLabelsAndDigestPin(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	r1, err := s.Put(ctx, testAsset("prompt", "support/system", "one"), "first")
	if err != nil {
		t.Fatal(err)
	}
	second := testAsset("prompt", "support/system", "two")
	second.Metadata = map[string]string{"m": ""}
	r2, err := s.Put(ctx, second, "second")
	if err != nil {
		t.Fatal(err)
	}
	if r1.Version == r2.Version || r1.Digest == r2.Digest {
		t.Fatalf("versions not distinct: %v %v", r1, r2)
	}
	again, err := s.Put(ctx, second, "same")
	if err != nil {
		t.Fatal(err)
	}
	if again != r2 {
		t.Fatalf("unchanged put = %v, want %v", again, r2)
	}
	if err := s.Label(ctx, r1, "prod"); err != nil {
		t.Fatal(err)
	}
	if err := s.Label(ctx, r2, "canary"); err != nil {
		t.Fatal(err)
	}
	prod, err := s.ResolveLabel(ctx, "prompt", "support/system", "prod")
	if err != nil || prod != r1 {
		t.Fatalf("prod = %v, %v", prod, err)
	}
	renamed := testAsset("prompt", "support/system", "two")
	renamed.Metadata = map[string]string{"new": ""}
	r3, err := s.Put(ctx, renamed, "rename empty metadata key")
	if err != nil {
		t.Fatal(err)
	}
	if r3.Version == r2.Version {
		t.Fatalf("empty metadata key rename reused %v", r3)
	}

	if err := s.Label(ctx, Ref{Kind: "prompt", Name: "support/system", Version: r2.Version}, "unpinned"); err != nil {
		t.Fatal(err)
	}
	unpinned, err := s.ResolveLabel(ctx, "prompt", "support/system", "unpinned")
	if err != nil || unpinned.Digest != r2.Digest {
		t.Fatalf("unpinned = %v, %v", unpinned, err)
	}
	got, err := s.Get(ctx, Ref{Kind: "prompt", Name: "support/system", Digest: r1.Digest})
	if err != nil || string(got.Data) != "one" {
		t.Fatalf("digest get = %q, %v", got.Data, err)
	}
	if _, err := s.Get(ctx, Ref{Kind: "prompt", Name: "support/system", Version: r2.Version, Digest: r1.Digest}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("mismatched digest err = %v", err)
	}
	h, err := s.History(ctx, "prompt", "support/system")
	if err != nil || len(h) != 3 || h[0].Ref != r3 || h[1].Ref != r2 || h[2].Ref != r1 {
		t.Fatalf("history = %#v, %v", h, err)
	}
}

func TestValidationRejectsUnsafeNames(t *testing.T) {
	for _, name := range []string{"", "/x", "../x", "a//b", `a\\b`, "a/./b", "a:b", "a/content", "a/asset.json", "a/Content"} {
		if err := ValidateName(name); !errors.Is(err, ErrInvalid) {
			t.Errorf("%q err = %v", name, err)
		}
	}
	if err := ValidateName("team/support/system"); err != nil {
		t.Fatal(err)
	}
}

func TestRouterDeterministicLabelsAndFallback(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	prodV, _ := s.Put(ctx, testAsset("prompt", "system", "prod"), "prod")
	canaryV, _ := s.Put(ctx, testAsset("prompt", "system", "canary"), "canary")
	_ = s.Label(ctx, prodV, "prod")
	_ = s.Label(ctx, canaryV, "canary")
	r, err := NewRouter(s, []RouteRule{{Kind: "prompt", Name: "system", Label: "canary", Percent: 100}})
	if err != nil {
		t.Fatal(err)
	}
	p := Principal{Tenant: "acme", User: "u1"}
	got1, err := r.Resolve(ctx, "prompt", "system", p)
	if err != nil {
		t.Fatal(err)
	}
	got2, err := r.Resolve(ctx, "prompt", "system", p)
	if err != nil {
		t.Fatal(err)
	}
	if got1 != canaryV || got2 != canaryV {
		t.Fatalf("canary refs = %v %v, want %v", got1, got2, canaryV)
	}
	r, err = NewRouter(s, []RouteRule{
		{Kind: "prompt", Name: "system", Label: "canary", Percent: 10},
		{Kind: "prompt", Name: "system", Label: "prod", Percent: 90},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := prodV
	if rolloutBucket("prompt", "system", p) < 10 {
		want = canaryV
	}
	bucketGot, err := r.Resolve(ctx, "prompt", "system", p)
	if err != nil || bucketGot != want {
		t.Fatalf("bucket ref = %v, want %v (err %v)", bucketGot, want, err)
	}

	r, err = NewRouter(s, []RouteRule{{Kind: "prompt", Name: "system", Label: "canary", Tenant: "other", Percent: 100}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := r.Resolve(ctx, "prompt", "system", p)
	if err != nil || got != prodV {
		t.Fatalf("prod fallback = %v, %v", got, err)
	}
}

func TestRouterRejectsOver100(t *testing.T) {
	_, err := NewRouter(NewMemoryStore(), []RouteRule{
		{Kind: "prompt", Name: "system", Label: "a", Percent: 60},
		{Kind: "prompt", Name: "system", Label: "b", Percent: 50},
	})
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("err = %v", err)
	}
	_, err = NewRouter(NewMemoryStore(), []RouteRule{
		{Kind: "prompt", Name: "system", Label: "a", Percent: 60},
		{Kind: "prompt", Name: "system", Tenant: "acme", Label: "b", Percent: 50},
	})
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("overlapping err = %v", err)
	}
}

func initGitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for _, args := range [][]string{
		{"init"},
		{"config", "user.name", "Asset Test"},
		{"config", "user.email", "assets@example.invalid"},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	return dir
}

func TestGitStoreUnchangedPutReturnsExistingVersion(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	ctx := context.Background()
	s, err := NewGitStore(initGitRepo(t))
	if err != nil {
		t.Fatal(err)
	}
	asset := testAsset("prompt", "unchanged", "same")
	first, err := s.Put(ctx, asset, "first")
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.Put(ctx, asset, "ignored")
	if err != nil {
		t.Fatal(err)
	}
	if second != first {
		t.Fatalf("unchanged put = %v, first %v", second, first)
	}
}

func TestGitStoreFreshRepositoryEmptyLookup(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	ctx := context.Background()
	s, err := NewGitStore(initGitRepo(t))
	if err != nil {
		t.Fatal(err)
	}
	h, err := s.History(ctx, "prompt", "missing")
	if err != nil || len(h) != 0 {
		t.Fatalf("fresh history = %#v, %v", h, err)
	}
	_, err = s.Get(ctx, Ref{Kind: "prompt", Name: "missing", Version: "latest"})
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("fresh latest err = %v", err)
	}
}

func TestGitStoreVersionsHistoryAndLabels(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	ctx := context.Background()
	s, err := NewGitStore(initGitRepo(t))
	if err != nil {
		t.Fatal(err)
	}
	r1, err := s.Put(ctx, testAsset("skill", "review/SKILL.md", "v1"), "v1")
	if err != nil {
		t.Fatal(err)
	}
	r2, err := s.Put(ctx, testAsset("skill", "review/SKILL.md", "v2"), "v2")
	if err != nil {
		t.Fatal(err)
	}
	if r1.Version == r2.Version || !validGitVersion(r1.Version) {
		t.Fatalf("versions = %q %q", r1.Version, r2.Version)
	}
	if string(r1.Digest) != Digest([]byte("v1")) {
		t.Fatalf("digest = %s", r1.Digest)
	}
	got, err := s.Get(ctx, r1)
	if err != nil || string(got.Data) != "v1" || got.MediaType != "text/plain" {
		t.Fatalf("old get = %#v, %v", got, err)
	}
	latest, err := s.Get(ctx, Ref{Kind: "skill", Name: "review/SKILL.md", Version: "latest"})
	if err != nil || string(latest.Data) != "v2" || latest.Version != r2.Version {
		t.Fatalf("latest = %#v, %v", latest, err)
	}
	h, err := s.History(ctx, "skill", "review/SKILL.md")
	if err != nil || len(h) != 2 || h[0].Ref.Version != r2.Version || h[1].Ref.Version != r1.Version {
		t.Fatalf("history = %#v, %v", h, err)
	}
	if err := s.Label(ctx, r1, "prod"); err != nil {
		t.Fatal(err)
	}
	prod, err := s.ResolveLabel(ctx, "skill", "review/SKILL.md", "prod")
	if err != nil || prod != r1 {
		t.Fatalf("prod = %v, %v", prod, err)
	}
	metaOnly := testAsset("skill", "review/SKILL.md", "v2")
	metaOnly.Metadata = map[string]string{"m": "2"}
	rm, err := s.Put(ctx, metaOnly, "metadata\n\nbody")
	if err != nil {
		t.Fatal(err)
	}
	if rm.Version == r2.Version {
		t.Fatalf("metadata-only put reused %v", rm)
	}
	metaGot, err := s.Get(ctx, rm)
	if err != nil || metaGot.Metadata["m"] != "2" {
		t.Fatalf("metadata-only get = %#v, %v", metaGot, err)
	}
	h, err = s.History(ctx, "skill", "review/SKILL.md")
	if err != nil || len(h) != 3 || h[0].Ref != rm || h[0].Message != "metadata\n\nbody" {
		t.Fatalf("metadata history = %#v, %v", h, err)
	}

	r3, err := s.Put(ctx, testAsset("skill", "review/SKILL.md", "v1"), "revert")
	if err != nil {
		t.Fatal(err)
	}
	if r3.Version == r1.Version || r3.Digest != r1.Digest {
		t.Fatalf("revert = %v, first %v", r3, r1)
	}
	byDigest, err := s.Get(ctx, Ref{Kind: "skill", Name: "review/SKILL.md", Digest: r1.Digest})
	if err != nil || byDigest.Version != r3.Version {
		t.Fatalf("digest latest = %#v, %v", byDigest, err)
	}
	if _, err := os.Stat(filepath.Join(s.root, "assets", "skill", "review", "SKILL.md", "content")); err != nil {
		t.Fatal(err)
	}

	binaryRef, err := s.Put(ctx, Asset{Kind: "prompt", Name: "binary", MediaType: "application/octet-stream", Data: []byte("a\r\n\x00b")}, "binary")
	if err != nil {
		t.Fatal(err)
	}
	binaryGot, err := s.Get(ctx, binaryRef)
	if err != nil || !bytes.Equal(binaryGot.Data, []byte("a\r\n\x00b")) {
		t.Fatalf("binary get = %q, %v", binaryGot.Data, err)
	}
	status := exec.Command("git", "status", "--porcelain")
	status.Dir = s.root
	if out, err := status.CombinedOutput(); err != nil || len(out) != 0 {
		t.Fatalf("git status = %q, %v", out, err)
	}
	contentPath := filepath.Join(s.root, "assets", "prompt", "binary", "content")
	if err := os.WriteFile(contentPath, []byte("manual edit"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, Asset{Kind: "prompt", Name: "binary", Data: []byte("new")}, "new"); err == nil {
		t.Fatal("put overwrote uncommitted worktree edit")
	}
}

func TestGitStorePreservesExecutableMode(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	ctx := context.Background()
	root := initGitRepo(t)
	s, err := NewGitStore(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, testAsset("prompt", "executable", "one"), "first"); err != nil {
		t.Fatal(err)
	}
	contentPath := filepath.Join(root, "assets", "prompt", "executable", "content")
	if err := os.Chmod(contentPath, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"add", "assets/prompt/executable/content"},
		{"commit", "-m", "executable"},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	if _, err := s.Put(ctx, testAsset("prompt", "executable", "one"), "unchanged"); err != nil {
		t.Fatalf("unchanged executable put: %v", err)
	}
	if _, err := s.Put(ctx, testAsset("prompt", "executable", "two"), "second"); err != nil {
		t.Fatalf("executable update: %v", err)
	}
	cmd := exec.Command("git", "ls-files", "-s", "--", "assets/prompt/executable/content")
	cmd.Dir = root
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git ls-files: %v\n%s", err, out)
	}
	if !bytes.Contains(out, []byte("100755 ")) {
		t.Fatalf("executable mode not preserved: %s", out)
	}
}

func TestGitStoreRetriesInterruptedExecutableWriteState(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	if runtime.GOOS == "windows" {
		t.Skip("executable bits unavailable")
	}
	ctx := context.Background()
	root := initGitRepo(t)
	s, err := NewGitStore(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, testAsset("prompt", "retry-executable", "one"), "first"); err != nil {
		t.Fatal(err)
	}
	contentPath := filepath.Join(root, "assets", "prompt", "retry-executable", "content")
	metaPath := filepath.Join(root, "assets", "prompt", "retry-executable", "asset.json")
	if err := os.Chmod(contentPath, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"add", "assets/prompt/retry-executable/content"},
		{"commit", "-m", "executable"},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	next := testAsset("prompt", "retry-executable", "two")
	meta, err := json.Marshal(gitMeta{MediaType: next.MediaType, Metadata: next.Metadata})
	if err != nil {
		t.Fatal(err)
	}
	meta = append(meta, '\n')
	if err := os.WriteFile(contentPath, next.Data, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(metaPath, meta, 0o644); err != nil {
		t.Fatal(err)
	}
	hash := func(data []byte) string {
		cmd := exec.Command("git", "hash-object", "-w", "--stdin")
		cmd.Dir = root
		cmd.Stdin = bytes.NewReader(data)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git hash-object: %v\n%s", err, out)
		}
		return string(bytes.TrimSpace(out))
	}
	for _, args := range [][]string{
		{"update-index", "--cacheinfo", "100755," + hash(next.Data) + ",assets/prompt/retry-executable/content"},
		{"update-index", "--cacheinfo", "100644," + hash(meta) + ",assets/prompt/retry-executable/asset.json"},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	if _, err := s.Put(ctx, next, "two"); err != nil {
		t.Fatalf("exact interrupted executable write state blocked retry: %v", err)
	}
}

func TestGitStoreStatRefreshLeavesUnrelatedFilesAlone(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	ctx := context.Background()
	root := initGitRepo(t)
	other := filepath.Join(root, "other.txt")
	if err := os.WriteFile(other, []byte("other\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"add", "other.txt"},
		{"commit", "-m", "other"},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	cmd := exec.Command("git", "hash-object", "other.txt")
	cmd.Dir = root
	blob, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git hash-object: %v\n%s", err, blob)
	}
	cmd = exec.Command("git", "update-index", "--cacheinfo", "100644,"+string(bytes.TrimSpace(blob))+",other.txt")
	cmd.Dir = root
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git update-index cacheinfo: %v\n%s", err, out)
	}
	s, err := NewGitStore(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, testAsset("prompt", "scoped-refresh", "one"), "first"); err != nil {
		t.Fatal(err)
	}
	cmd = exec.Command("git", "ls-files", "--debug", "-s", "--", "other.txt")
	cmd.Dir = root
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git ls-files: %v\n%s", err, out)
	}
	if !bytes.Contains(out, []byte("mtime: 0:0")) {
		t.Fatalf("asset put refreshed unrelated index stat: %s", out)
	}
}

func TestGitStoreIgnoreStatDoesNotBlockOwnWrites(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	ctx := context.Background()
	root := initGitRepo(t)
	cmd := exec.Command("git", "config", "core.ignoreStat", "true")
	cmd.Dir = root
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git config core.ignoreStat: %v\n%s", err, out)
	}
	s, err := NewGitStore(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, testAsset("prompt", "ignorestat", "a\nb"), "first"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, testAsset("prompt", "ignorestat", "a\nc"), "second"); err != nil {
		t.Fatalf("ignoreStat blocked second put: %v", err)
	}
}

func TestGitStoreRefusesStagedModeEdit(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	ctx := context.Background()
	root := initGitRepo(t)
	s, err := NewGitStore(root)
	if err != nil {
		t.Fatal(err)
	}
	asset := testAsset("prompt", "staged-mode", "one")
	if _, err := s.Put(ctx, asset, "first"); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("git", "update-index", "--chmod=+x", "assets/prompt/staged-mode/content")
	cmd.Dir = root
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git update-index chmod: %v\n%s", err, out)
	}
	if _, err := s.Put(ctx, asset, "unchanged"); err == nil {
		t.Fatal("put accepted staged mode edit")
	}
}

func TestGitStoreRefusesLineEndingEditWithIgnoreStat(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	ctx := context.Background()
	root := initGitRepo(t)
	if err := os.WriteFile(filepath.Join(root, ".gitattributes"), []byte("assets/** text\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"config", "core.ignoreStat", "true"},
		{"config", "core.autocrlf", "true"},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	s, err := NewGitStore(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, testAsset("prompt", "ignorestat-eol", "a\nb"), "first"); err != nil {
		t.Fatal(err)
	}
	contentPath := filepath.Join(root, "assets", "prompt", "ignorestat-eol", "content")
	if err := os.WriteFile(contentPath, []byte("a\nb"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, testAsset("prompt", "ignorestat-eol", "a\nc"), "second"); err == nil {
		t.Fatal("put overwrote line-ending edit with ignoreStat")
	}
}

func TestGitStoreRefusesUnstagedModeEditWithIgnoreStat(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	if runtime.GOOS == "windows" {
		t.Skip("executable bits unavailable")
	}
	ctx := context.Background()
	root := initGitRepo(t)
	cmd := exec.Command("git", "config", "core.ignoreStat", "true")
	cmd.Dir = root
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git config core.ignoreStat: %v\n%s", err, out)
	}
	s, err := NewGitStore(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, testAsset("prompt", "mode-edit", "one"), "first"); err != nil {
		t.Fatal(err)
	}
	contentPath := filepath.Join(root, "assets", "prompt", "mode-edit", "content")
	if err := os.Chmod(contentPath, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, testAsset("prompt", "mode-edit", "two"), "second"); err == nil {
		t.Fatal("put overwrote unstaged mode edit")
	}
	info, err := os.Stat(contentPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm()&0o111 == 0 {
		t.Fatal("unstaged executable bit was cleared")
	}
}

func TestGitStoreIgnoresRequiredCleanFilterFailure(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	ctx := context.Background()
	root := initGitRepo(t)
	if err := os.WriteFile(filepath.Join(root, ".gitattributes"), []byte("assets/** filter=reject\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"config", "filter.reject.required", "true"},
		{"config", "filter.reject.clean", "exit 1"},
		{"config", "filter.reject.smudge", "cat"},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	s, err := NewGitStore(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, testAsset("prompt", "filter", "one"), "first"); err != nil {
		t.Fatalf("required clean filter blocked first put: %v", err)
	}
	if _, err := s.Put(ctx, testAsset("prompt", "filter", "two"), "second"); err != nil {
		t.Fatalf("required clean filter blocked second put: %v", err)
	}
}

func TestGitStoreAcceptsRawTextCheckoutBytes(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	ctx := context.Background()
	root := initGitRepo(t)
	if err := os.WriteFile(filepath.Join(root, ".gitattributes"), []byte("assets/** text\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	s, err := NewGitStore(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, testAsset("prompt", "raw", "a\r\nb"), "first"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, testAsset("prompt", "raw", "a\r\nc"), "second"); err != nil {
		t.Fatalf("raw text checkout blocked second put: %v", err)
	}
}

func TestGitStoreAcceptsPreconversionLFCheckout(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	ctx := context.Background()
	root := initGitRepo(t)
	if err := os.WriteFile(filepath.Join(root, ".gitattributes"), []byte("assets/** text\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	s, err := NewGitStore(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, testAsset("prompt", "preconvert", "a\nb"), "first"); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("git", "config", "core.autocrlf", "true")
	cmd.Dir = root
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git config core.autocrlf: %v\n%s", err, out)
	}
	if _, err := s.Put(ctx, testAsset("prompt", "preconvert", "a\nc"), "second"); err != nil {
		t.Fatalf("pre-conversion lf checkout blocked second put: %v", err)
	}
}

func TestGitStoreRefusesLineEndingEditAfterConvertedWrite(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	ctx := context.Background()
	root := initGitRepo(t)
	if err := os.WriteFile(filepath.Join(root, ".gitattributes"), []byte("assets/** text\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("git", "config", "core.autocrlf", "true")
	cmd.Dir = root
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git config core.autocrlf: %v\n%s", err, out)
	}
	s, err := NewGitStore(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, testAsset("prompt", "edited-eol", "a\nb"), "first"); err != nil {
		t.Fatal(err)
	}
	contentPath := filepath.Join(root, "assets", "prompt", "edited-eol", "content")
	if err := os.WriteFile(contentPath, []byte("a\nb"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, testAsset("prompt", "edited-eol", "a\nc"), "second"); err == nil {
		t.Fatal("put overwrote line-ending edit")
	}
	content, err := os.ReadFile(contentPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(content, []byte("a\nb")) {
		t.Fatalf("line-ending edit overwritten: %q", content)
	}
}

func TestGitStoreRefusesAssumeUnchangedEdits(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	ctx := context.Background()
	s, err := NewGitStore(initGitRepo(t))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, testAsset("prompt", "guarded", "one"), "first"); err != nil {
		t.Fatal(err)
	}
	contentPath := filepath.Join(s.root, "assets", "prompt", "guarded", "content")
	if err := os.WriteFile(contentPath, []byte("local edit"), 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("git", "update-index", "--assume-unchanged", "assets/prompt/guarded/content")
	cmd.Dir = s.root
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("assume unchanged: %v\n%s", err, out)
	}
	if _, err := s.Put(ctx, testAsset("prompt", "guarded", "two"), "second"); err == nil {
		t.Fatal("assume-unchanged local edit did not block put")
	}
	got, err := os.ReadFile(contentPath)
	if err != nil || string(got) != "local edit" {
		t.Fatalf("local edit = %q, %v", got, err)
	}
}

func TestGitStoreAcceptsConvertedCleanCheckout(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	ctx := context.Background()
	src := initGitRepo(t)
	srcStore, err := NewGitStore(src)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := srcStore.Put(ctx, testAsset("prompt", "lines", "a\nb"), "first"); err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(t.TempDir(), "clone")
	cmd := exec.Command("git", "-c", "core.autocrlf=true", "clone", src, root)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git clone: %v\n%s", err, out)
	}
	for _, args := range [][]string{
		{"config", "user.name", "Asset Test"},
		{"config", "user.email", "assets@example.invalid"},
		{"config", "core.autocrlf", "true"},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	content, err := os.ReadFile(filepath.Join(root, "assets", "prompt", "lines", "content"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(content, []byte("a\r\nb")) {
		t.Fatalf("checkout content = %q", content)
	}
	s, err := NewGitStore(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, testAsset("prompt", "lines", "a\nc"), "second"); err != nil {
		t.Fatalf("converted clean checkout blocked put: %v", err)
	}
}

func TestGitStoreRetriesInterruptedWriteState(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	ctx := context.Background()
	s, err := NewGitStore(initGitRepo(t))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, testAsset("prompt", "retry", "one"), "one"); err != nil {
		t.Fatal(err)
	}
	next := testAsset("prompt", "retry", "two-longer")
	meta, err := json.Marshal(gitMeta{MediaType: next.MediaType, Metadata: next.Metadata})
	if err != nil {
		t.Fatal(err)
	}
	meta = append(meta, '\n')
	if err := os.WriteFile(filepath.Join(s.root, "assets", "prompt", "retry", "content"), next.Data, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(s.root, "assets", "prompt", "retry", "asset.json"), meta, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, next, "two"); err != nil {
		t.Fatalf("exact interrupted write state blocked retry: %v", err)
	}
}

func TestGitStoreIgnoresWorktreeTextConversion(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	ctx := context.Background()
	root := initGitRepo(t)
	cmd := exec.Command("git", "config", "core.autocrlf", "true")
	cmd.Dir = root
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git config core.autocrlf: %v\n%s", err, out)
	}
	s, err := NewGitStore(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, Asset{Kind: "prompt", Name: "crlf", Data: []byte("a\r\nb")}, "first"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, Asset{Kind: "prompt", Name: "crlf", Data: []byte("a\r\nc")}, "second"); err != nil {
		t.Fatalf("converted checkout blocked second put: %v", err)
	}
	if _, err := s.Put(ctx, Asset{Kind: "prompt", Name: "lf", Data: []byte("a\nb")}, "lf first"); err != nil {
		t.Fatal(err)
	}
	content, err := os.ReadFile(filepath.Join(s.root, "assets", "prompt", "lf", "content"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(content, []byte("a\r\nb")) {
		t.Fatalf("filtered lf checkout = %q", content)
	}
	if _, err := s.Put(ctx, Asset{Kind: "prompt", Name: "lf", Data: []byte("a\nc")}, "lf second"); err != nil {
		t.Fatalf("filtered checkout blocked second lf put: %v", err)
	}
}

func TestGitStoreCanceledHeadCheckReturnsError(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	s, err := NewGitStore(initGitRepo(t))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.History(ctx, "prompt", "missing"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled history err = %v", err)
	}
	_, err = s.Get(ctx, Ref{Kind: "prompt", Name: "missing", Version: "latest"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled get err = %v", err)
	}
}

func TestGitStoreBracketNamesAreLiteral(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	ctx := context.Background()
	s, err := NewGitStore(initGitRepo(t))
	if err != nil {
		t.Fatal(err)
	}
	literalRef, err := s.Put(ctx, testAsset("prompt", "bracket[1]", "literal"), "literal")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, testAsset("prompt", "bracket1", "sibling"), "sibling"); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get(ctx, Ref{Kind: "prompt", Name: "bracket[1]", Version: "latest"})
	if err != nil || got.Version != literalRef.Version || string(got.Data) != "literal" {
		t.Fatalf("literal latest = %#v, %v", got, err)
	}
	h, err := s.History(ctx, "prompt", "bracket[1]")
	if err != nil || len(h) != 1 || h[0].Ref != literalRef {
		t.Fatalf("literal history = %#v, %v", h, err)
	}
}

func TestGitStoreConcurrentPuts(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	ctx := context.Background()
	root := initGitRepo(t)
	s, err := NewGitStore(root)
	if err != nil {
		t.Fatal(err)
	}
	s2, err := NewGitStore(root)
	if err != nil {
		t.Fatal(err)
	}
	stores := []*GitStore{s, s2}
	errs := make(chan error, 6)
	for i := range 6 {
		go func() {
			_, err := stores[i%2].Put(ctx, Asset{Kind: "prompt", Name: "concurrent", Data: []byte{byte(i)}}, "put")
			errs <- err
		}()
	}
	for range 6 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	h, err := s.History(ctx, "prompt", "concurrent")
	if err != nil || len(h) != 6 {
		t.Fatalf("history len = %d, %v", len(h), err)
	}
}
