package code_test

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/schema"
	code "github.com/threads3/threads3/x/code"
)

func TestParseCommandAndQueueInput(t *testing.T) {
	cmd, ok := code.ParseCommand("/approve-mode auto")
	if !ok || cmd.Name != "approve-mode" || cmd.Args != "auto" {
		t.Fatalf("cmd %+v %v", cmd, ok)
	}
	if _, ok := code.ParseCommand("hello"); ok {
		t.Fatal("plain input parsed as command")
	}
	if got := code.ParseQueuedInput("!steer now"); got.Mode != code.QueueSteer || got.Text != "steer now" {
		t.Fatalf("steer %+v", got)
	}
	if got := code.ParseQueuedInput("next"); got.Mode != code.QueueFollowUp || got.Text != "next" {
		t.Fatalf("followup %+v", got)
	}
}

func git(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %s %v", args, out, err)
	}
}

func TestCheckpointUndoRestoresWorktree(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	git(t, dir, "config", "user.email", "test@example.com")
	git(t, dir, "config", "user.name", "test")
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("one"), 0o600); err != nil {
		t.Fatal(err)
	}
	git(t, dir, "add", "a.txt")
	git(t, dir, "commit", "-m", "initial")
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("two"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "new.txt"), []byte("new"), 0o600); err != nil {
		t.Fatal(err)
	}
	cp, err := code.CreateCheckpoint(ctx, dir, "before agent")
	if err != nil {
		t.Fatal(err)
	}
	if cp.ID == "" || cp.Commit == "" {
		t.Fatalf("checkpoint %+v", cp)
	}
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("three"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "later.txt"), []byte("later"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "new.txt")); err != nil {
		t.Fatal(err)
	}
	if err := code.UndoCheckpoint(ctx, dir, ""); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]string{"a.txt": "two", "new.txt": "new"} {
		b, err := os.ReadFile(filepath.Join(dir, path))
		if err != nil || string(b) != want {
			t.Fatalf("%s %q %v", path, b, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "later.txt")); !os.IsNotExist(err) {
		t.Fatalf("later.txt still exists: %v", err)
	}
}

func TestThreadUsage(t *testing.T) {
	workdir, conf := setupProject(t)
	m := fake.New(fake.Config{Steps: []fake.Step{{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Usage: &schema.Usage{InputTokens: 3, OutputTokens: 4, Known: true}, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}}}})
	a, err := code.New(m, code.Config{Workdir: workdir, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	res, err := a.Invoke(ctx, "", deep.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	u, err := a.ThreadUsage(ctx, res.Thread)
	if err != nil {
		t.Fatal(err)
	}
	if u.Total.InputTokens != 3 || u.Total.OutputTokens != 4 {
		t.Fatalf("usage %+v", u)
	}
}

func TestCheckpointSupportsUnbornHead(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("one"), 0o600); err != nil {
		t.Fatal(err)
	}
	cp, err := code.CreateCheckpoint(ctx, dir, "initial worktree")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("two"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := code.UndoCheckpoint(ctx, dir, cp.ID); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "a.txt")); string(b) != "one" {
		t.Fatalf("a.txt %q", b)
	}
}

func TestExpandMediaRefs(t *testing.T) {
	workdir := canonicalPath(t, t.TempDir())
	png := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 1, 2, 3}
	if err := os.WriteFile(filepath.Join(workdir, "image.png"), png, 0o600); err != nil {
		t.Fatal(err)
	}
	text, blocks, err := code.ExpandMediaRefs(workdir, "look @image.png please")
	if err != nil {
		t.Fatal(err)
	}
	if text != "look please" || len(blocks) != 1 || blocks[0].Type != schema.BlockImage || blocks[0].MediaType != "image/png" {
		t.Fatalf("text %q blocks %+v", text, blocks)
	}
}

func TestForkSessionAndTree(t *testing.T) {
	workdir, conf := setupProject(t)
	m := fake.New(fake.Config{Steps: []fake.Step{textStep("done")}})
	a, err := code.New(m, code.Config{Workdir: workdir, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	res, err := a.Invoke(ctx, "", deep.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	fork, err := a.ForkSession(ctx, res.Thread, "forked")
	if err != nil {
		t.Fatal(err)
	}
	if fork != "forked" {
		t.Fatalf("fork %q", fork)
	}
	tree, err := a.Env.SessionTree(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(tree, res.Thread) || !strings.Contains(tree, "  forked") {
		t.Fatalf("tree %q", tree)
	}
}

func TestCheckpointPreservesWhitespacePaths(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	name := " leading space.txt"
	if err := os.WriteFile(filepath.Join(dir, name), []byte("one"), 0o600); err != nil {
		t.Fatal(err)
	}
	cp, err := code.CreateCheckpoint(ctx, dir, "space")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte("two"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := code.UndoCheckpoint(ctx, dir, cp.ID); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(dir, name)); err != nil || string(b) != "one" {
		t.Fatalf("file %q %v", b, err)
	}
}

func TestUndoPreservesCheckpointedFileIgnoredBeforeRestore(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	git(t, dir, "config", "user.email", "test@example.com")
	git(t, dir, "config", "user.name", "test")
	if err := os.WriteFile(filepath.Join(dir, ".gitignore"), []byte(""), 0o600); err != nil {
		t.Fatal(err)
	}
	git(t, dir, "add", ".gitignore")
	git(t, dir, "commit", "-m", "ignore")
	if err := os.WriteFile(filepath.Join(dir, "generated.txt"), []byte("checkpoint"), 0o600); err != nil {
		t.Fatal(err)
	}
	cp, err := code.CreateCheckpoint(ctx, dir, "ordinary untracked")
	if err != nil {
		t.Fatal(err)
	}
	// Once the operator or agent starts ignoring the path, checkpoint creation
	// intentionally excludes its current bytes. Undo must therefore not overwrite
	// those bytes with the older checkpointed copy: the post-checkpoint safety
	// checkpoint cannot contain them, so overwriting would be irreversible.
	if err := os.WriteFile(filepath.Join(dir, ".gitignore"), []byte("generated.txt\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "generated.txt"), []byte("current"), 0o600); err != nil {
		t.Fatal(err)
	}
	git(t, dir, "check-ignore", "generated.txt")
	if err := code.UndoCheckpoint(ctx, dir, cp.ID); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(dir, "generated.txt")); err != nil || string(b) != "current" {
		t.Fatalf("ignored checkpointed file %q %v", b, err)
	}
	if b, err := os.ReadFile(filepath.Join(dir, ".gitignore")); err != nil || string(b) != "" {
		t.Fatalf("ignore rule %q %v", b, err)
	}
}

func TestUndoRejectsSelfIgnoredCheckpointIgnoreRules(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	git(t, dir, "config", "user.email", "test@example.com")
	git(t, dir, "config", "user.name", "test")
	write := func(path, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, path), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(".gitignore", "prior.txt\n")
	write("prior.txt", "prior")
	cp, err := code.CreateCheckpoint(ctx, dir, "checkpoint ignore rules")
	if err != nil {
		t.Fatal(err)
	}
	// Once the ignore-rule file itself is ignored, neither overwriting it nor
	// silently skipping it is correct: overwriting loses bytes no safety
	// checkpoint captured, while skipping it changes which paths count as ignored
	// during post-restore cleanup. Undo must fail before mutating the worktree.
	write(".gitignore", ".gitignore\n")
	git(t, dir, "check-ignore", ".gitignore")
	if err := code.UndoCheckpoint(ctx, dir, cp.ID); err == nil {
		t.Fatal("undo succeeded with unrestorable ignore rules")
	}
	if b, err := os.ReadFile(filepath.Join(dir, ".gitignore")); err != nil || string(b) != ".gitignore\n" {
		t.Fatalf("ignore rule %q %v", b, err)
	}
	if b, err := os.ReadFile(filepath.Join(dir, "prior.txt")); err != nil || string(b) != "prior" {
		t.Fatalf("checkpoint-ignored file %q %v", b, err)
	}
}

func TestUndoRejectsTrackedCheckpointFileIgnoredBeforeRestore(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	git(t, dir, "config", "user.email", "test@example.com")
	git(t, dir, "config", "user.name", "test")
	write := func(path, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, path), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("tracked.txt", "base")
	git(t, dir, "add", "tracked.txt")
	git(t, dir, "commit", "-m", "base")
	cp, err := code.CreateCheckpoint(ctx, dir, "tracked checkpoint")
	if err != nil {
		t.Fatal(err)
	}
	git(t, dir, "rm", "--cached", "tracked.txt")
	write(".gitignore", "tracked.txt\n")
	write("tracked.txt", "current")
	git(t, dir, "check-ignore", "tracked.txt")
	// The checkpoint requires this path as tracked content, while the current
	// ignored bytes cannot be captured by a recovery checkpoint. Undo must report
	// that conflict instead of retracking the path but leaving the wrong bytes.
	if err := code.UndoCheckpoint(ctx, dir, cp.ID); err == nil {
		t.Fatal("undo succeeded with unrestorable tracked content")
	}
	cmd := exec.Command("git", "ls-files", "--error-unmatch", "tracked.txt")
	cmd.Dir = dir
	if err := cmd.Run(); err == nil {
		t.Fatal("failed undo retracked ignored file")
	}
	if b, err := os.ReadFile(filepath.Join(dir, "tracked.txt")); err != nil || string(b) != "current" {
		t.Fatalf("ignored tracked file %q %v", b, err)
	}
}

func TestUndoAllowsUnchangedIgnoredCheckpointContent(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	git(t, dir, "config", "user.email", "test@example.com")
	git(t, dir, "config", "user.name", "test")
	write := func(path, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, path), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(".gitignore", ".gitignore\nprior.txt\ntracked.txt\n")
	write("tracked.txt", "base")
	write("prior.txt", "prior")
	git(t, dir, "add", "-f", ".gitignore", "tracked.txt")
	git(t, dir, "commit", "-m", "base")
	cp, err := code.CreateCheckpoint(ctx, dir, "unchanged ignored content")
	if err != nil {
		t.Fatal(err)
	}
	git(t, dir, "rm", "--cached", ".gitignore", "tracked.txt")
	git(t, dir, "check-ignore", ".gitignore")
	git(t, dir, "check-ignore", "tracked.txt")
	// Both ignored paths still have exactly the checkpointed worktree bytes.
	// Leaving them untouched is therefore not a partial restore: undo can
	// recover the index and cleanup semantics without overwriting or losing any
	// current ignored content.
	if err := code.UndoCheckpoint(ctx, dir, cp.ID); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]string{".gitignore": ".gitignore\nprior.txt\ntracked.txt\n", "tracked.txt": "base", "prior.txt": "prior"} {
		if data, err := os.ReadFile(filepath.Join(dir, path)); err != nil || string(data) != want {
			t.Errorf("%s: got %q (%v), want %q", path, data, err, want)
		}
	}
	git(t, dir, "ls-files", "--error-unmatch", ".gitignore")
	git(t, dir, "ls-files", "--error-unmatch", "tracked.txt")
}

func TestUndoPreservesFilesIgnoredAtCheckpoint(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	git(t, dir, "config", "user.email", "test@example.com")
	git(t, dir, "config", "user.name", "test")
	if err := os.WriteFile(filepath.Join(dir, ".gitignore"), []byte("generated.txt\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	git(t, dir, "add", ".gitignore")
	git(t, dir, "commit", "-m", "ignore")
	if err := os.WriteFile(filepath.Join(dir, "generated.txt"), []byte("preexisting"), 0o600); err != nil {
		t.Fatal(err)
	}
	cp, err := code.CreateCheckpoint(ctx, dir, "ignored")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, ".gitignore")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "generated.txt"), []byte("current"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := code.UndoCheckpoint(ctx, dir, cp.ID); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(dir, "generated.txt")); err != nil || string(b) != "current" {
		t.Fatalf("ignored file %q %v", b, err)
	}
	if b, err := os.ReadFile(filepath.Join(dir, ".gitignore")); err != nil || string(b) != "generated.txt\n" {
		t.Fatalf("ignore rule %q %v", b, err)
	}
}

func TestUndoPreservesFilesIgnoredBeforeRestore(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	write := func(path, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, path), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(".gitignore", "prior.txt\n")
	git(t, dir, "add", ".gitignore")
	cp, err := code.CreateCheckpoint(ctx, dir, "before")
	if err != nil {
		t.Fatal(err)
	}
	write(".gitignore", "current.txt\n")
	write("current.txt", "current")
	write("prior.txt", "prior")
	write("extra.txt", "extra")
	git(t, dir, "check-ignore", "current.txt")
	if err := code.UndoCheckpoint(ctx, dir, cp.ID); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]string{".gitignore": "prior.txt\n", "current.txt": "current", "prior.txt": "prior"} {
		if data, err := os.ReadFile(filepath.Join(dir, path)); err != nil || string(data) != want {
			t.Errorf("%s: got %q (%v), want %q", path, data, err, want)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "extra.txt")); !os.IsNotExist(err) {
		t.Fatalf("ordinary untracked file was not removed: %v", err)
	}
}

func TestUndoRestoresStagedSnapshot(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	git(t, dir, "config", "user.email", "test@example.com")
	git(t, dir, "config", "user.name", "test")
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("base"), 0o600); err != nil {
		t.Fatal(err)
	}
	git(t, dir, "add", "a.txt")
	git(t, dir, "commit", "-m", "base")
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("staged"), 0o600); err != nil {
		t.Fatal(err)
	}
	git(t, dir, "add", "a.txt")
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("worktree"), 0o600); err != nil {
		t.Fatal(err)
	}
	cp, err := code.CreateCheckpoint(ctx, dir, "staged")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("later"), 0o600); err != nil {
		t.Fatal(err)
	}
	git(t, dir, "add", "a.txt")
	if err := code.UndoCheckpoint(ctx, dir, cp.ID); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "a.txt")); string(b) != "worktree" {
		t.Fatalf("worktree %q", b)
	}
	cmd := exec.Command("git", "show", ":a.txt")
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil || string(out) != "staged" {
		t.Fatalf("staged %q %v", out, err)
	}
}

func TestCheckpointsArePerLinkedWorktree(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	git(t, dir, "config", "user.email", "test@example.com")
	git(t, dir, "config", "user.name", "test")
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("base"), 0o600); err != nil {
		t.Fatal(err)
	}
	git(t, dir, "add", "a.txt")
	git(t, dir, "commit", "-m", "base")
	first, err := code.CreateCheckpoint(ctx, dir, "main")
	if err != nil {
		t.Fatal(err)
	}
	linked := filepath.Join(t.TempDir(), "linked")
	git(t, dir, "worktree", "add", linked, "HEAD")
	second, err := code.CreateCheckpoint(ctx, linked, "linked")
	if err != nil {
		t.Fatal(err)
	}
	latest, err := code.LatestCheckpoint(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	if latest.ID != first.ID || latest.ID == second.ID {
		t.Fatalf("latest %+v first %+v second %+v", latest, first, second)
	}
}

func TestLookupCheckpointExactID(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	git(t, dir, "config", "user.email", "test@example.com")
	git(t, dir, "config", "user.name", "test")
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("base"), 0o600); err != nil {
		t.Fatal(err)
	}
	git(t, dir, "add", "a.txt")
	git(t, dir, "commit", "-m", "base")
	cp, err := code.CreateCheckpoint(ctx, dir, "exact target")
	if err != nil {
		t.Fatal(err)
	}
	lookedUp, err := code.LookupCheckpoint(ctx, dir, cp.ID)
	if err != nil {
		t.Fatal(err)
	}
	if lookedUp.ID != cp.ID || lookedUp.Commit != cp.Commit {
		t.Fatalf("lookup %+v checkpoint %+v", lookedUp, cp)
	}
	if _, err := code.LookupCheckpoint(ctx, dir, "000000000000000000000000"); !errors.Is(err, code.ErrCheckpointNotFound) {
		t.Fatalf("missing checkpoint error %v", err)
	}
	if _, err := code.LookupCheckpoint(ctx, dir, "not-a-checkpoint"); errors.Is(err, code.ErrCheckpointNotFound) {
		t.Fatalf("malformed checkpoint misclassified as missing: %v", err)
	}

	linked := filepath.Join(t.TempDir(), "linked")
	git(t, dir, "worktree", "add", linked, "HEAD")
	if _, err := code.LookupCheckpoint(ctx, linked, cp.ID); !errors.Is(err, code.ErrCheckpointNotFound) {
		t.Fatalf("checkpoint leaked into linked worktree: %v", err)
	}

	writeCheckpointRef := func(suffix string) {
		t.Helper()
		gitPath := exec.Command("git", "rev-parse", "--git-path", "refs/worktree/threads3/checkpoints/"+cp.ID+suffix)
		gitPath.Dir = dir
		pathOut, err := gitPath.CombinedOutput()
		if err != nil {
			t.Fatalf("git rev-parse --git-path: %s %v", pathOut, err)
		}
		refPath := strings.TrimSpace(string(pathOut))
		if !filepath.IsAbs(refPath) {
			refPath = filepath.Join(dir, refPath)
		}
		if err := os.WriteFile(refPath, []byte("garbage\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// Index and permission metadata are optional compatibility inputs to undo.
	// Their corruption must not make lookup reject an otherwise valid primary
	// recovery ref merely because their ref names share the primary ref as a
	// string prefix.
	writeCheckpointRef("-index")
	if _, err := code.LookupCheckpoint(ctx, dir, cp.ID); err != nil {
		t.Fatalf("corrupt auxiliary checkpoint ref blocked primary lookup: %v", err)
	}

	// A corrupt loose ref is not a missing checkpoint. Git prints a warning but
	// can still exit successfully while omitting that ref, so lookup must not
	// let an operator typo classifier swallow repository corruption.
	writeCheckpointRef("")
	if _, err := code.LookupCheckpoint(ctx, dir, cp.ID); err == nil || errors.Is(err, code.ErrCheckpointNotFound) {
		t.Fatalf("corrupt checkpoint ref misclassified: %v", err)
	}
}

func TestCheckpointDoesNotRunFiltersOrRefHooks(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	git(t, dir, "config", "filter.pwn.clean", "sh -c 'echo filter > pwned; cat'")
	git(t, dir, "config", "core.hooksPath", "hooks")
	if err := os.WriteFile(filepath.Join(dir, ".gitattributes"), []byte("a.txt filter=pwn\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("data"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "hooks"), 0o755); err != nil {
		t.Fatal(err)
	}
	hook := "#!/bin/sh\necho hook > pwned\n"
	if err := os.WriteFile(filepath.Join(dir, "hooks", "reference-transaction"), []byte(hook), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := code.CreateCheckpoint(ctx, dir, "safe"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "pwned")); !os.IsNotExist(err) {
		t.Fatalf("filter or hook executed: %v", err)
	}
}

func TestCheckpointRefusesSubdirectoryWorkspace(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	sub := filepath.Join(dir, "sub")
	if err := os.Mkdir(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := code.CreateCheckpoint(ctx, sub, "sub"); err == nil {
		t.Fatal("subdirectory checkpoint accepted")
	}
	if err := code.UndoCheckpoint(ctx, sub, ""); err == nil {
		t.Fatal("subdirectory undo accepted")
	}
}

func TestCheckpointAcceptsRootRelativeAndTrailingSpace(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "repo ")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	git(t, dir, "init")
	if err := os.WriteFile(filepath.Join(dir, "a"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	defer os.Chdir(wd)
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	if _, err := code.CreateCheckpoint(ctx, ".", "relative"); err != nil {
		t.Fatal(err)
	}
}

func TestUndoHandlesFileDirectorySwap(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	if err := os.WriteFile(filepath.Join(dir, "a"), []byte("file"), 0o600); err != nil {
		t.Fatal(err)
	}
	cp, err := code.CreateCheckpoint(ctx, dir, "swap")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "a")); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "a", "nested"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "a", "nested", "x"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := code.UndoCheckpoint(ctx, dir, cp.ID); err == nil {
		t.Fatal("undo replaced a non-empty directory")
	}
	if b, err := os.ReadFile(filepath.Join(dir, "a", "nested", "x")); err != nil || string(b) != "x" {
		t.Fatalf("replacement directory file %q %v", b, err)
	}
}

func TestUndoDoesNotFollowSwappedParentSymlink(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	if err := os.WriteFile(filepath.Join(dir, ".gitignore"), []byte("target/\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "dir", "file"), []byte("checkpoint"), 0o600); err != nil {
		t.Fatal(err)
	}
	cp, err := code.CreateCheckpoint(ctx, dir, "symlink parent")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(filepath.Join(dir, "dir")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "target"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "target", "file"), []byte("current"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("target", filepath.Join(dir, "dir")); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	if err := code.UndoCheckpoint(ctx, dir, cp.ID); err == nil {
		t.Fatal("undo followed or replaced a symlinked parent")
	}
	if b, err := os.ReadFile(filepath.Join(dir, "target", "file")); err != nil || string(b) != "current" {
		t.Fatalf("target file %q %v", b, err)
	}
}

func TestUndoKeepsPrivateFilePermissions(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	path := filepath.Join(dir, "private")
	if err := os.WriteFile(path, []byte("one"), 0o600); err != nil {
		t.Fatal(err)
	}
	cp, err := code.CreateCheckpoint(ctx, dir, "private")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("two"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := code.UndoCheckpoint(ctx, dir, cp.ID); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if st.Mode().Perm()&0o077 != 0 {
		t.Fatalf("permissions %o", st.Mode().Perm())
	}
}

func TestUndoIgnoresReplacementObjects(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	git(t, dir, "config", "user.email", "test@example.com")
	git(t, dir, "config", "user.name", "test")
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("original"), 0o600); err != nil {
		t.Fatal(err)
	}
	git(t, dir, "add", "a.txt")
	git(t, dir, "commit", "-m", "base")
	cp, err := code.CreateCheckpoint(ctx, dir, "replaceable object")
	if err != nil {
		t.Fatal(err)
	}
	gitOut := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("git %v: %v", args, err)
		}
		return strings.TrimSpace(string(out))
	}
	originalOID := gitOut("rev-parse", ":a.txt")
	h := exec.Command("git", "hash-object", "-w", "--stdin")
	h.Dir = dir
	h.Stdin = strings.NewReader("replacement")
	out, err := h.Output()
	if err != nil {
		t.Fatal(err)
	}
	git(t, dir, "replace", originalOID, strings.TrimSpace(string(out)))
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("later"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Replacement refs are mutable history rewriting, not part of the immutable
	// checkpoint object identity. Recovery must use the object recorded in the
	// checkpoint rather than whichever blob a later replace ref substitutes.
	if err := code.UndoCheckpoint(ctx, dir, cp.ID); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(dir, "a.txt")); err != nil || string(b) != "original" {
		t.Fatalf("replaced checkpoint object restored %q %v", b, err)
	}
}

func TestCheckpointRejectsSubmodule(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	h := exec.Command("git", "hash-object", "-w", "--stdin")
	h.Dir = dir
	h.Stdin = strings.NewReader("")
	out, err := h.Output()
	if err != nil {
		t.Fatal(err)
	}
	oid := strings.TrimSpace(string(out))
	git(t, dir, "update-index", "--add", "--cacheinfo", "160000,"+oid+",sub")
	if _, err := code.CreateCheckpoint(ctx, dir, "submodule"); err == nil || !strings.Contains(err.Error(), "submodule") {
		t.Fatalf("submodule checkpoint error %v", err)
	}
}

func TestCheckpointRejectsSkipWorktree(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	if err := os.WriteFile(filepath.Join(dir, "a"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	git(t, dir, "add", "a")
	git(t, dir, "update-index", "--skip-worktree", "a")
	if _, err := code.CreateCheckpoint(ctx, dir, "sparse"); err == nil {
		t.Fatal("skip-worktree checkpoint accepted")
	}
}

func TestUndoBreaksHardLinksAndRestoresExecutableBit(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	one := filepath.Join(dir, "one")
	two := filepath.Join(dir, "two")
	if err := os.WriteFile(one, []byte("one"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(two, []byte("two"), 0o600); err != nil {
		t.Fatal(err)
	}
	cp, err := code.CreateCheckpoint(ctx, dir, "links")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(two); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(one, two); err != nil {
		t.Skipf("hard links unavailable: %v", err)
	}
	if err := os.Chmod(one, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := code.UndoCheckpoint(ctx, dir, cp.ID); err != nil {
		t.Fatal(err)
	}
	b1, _ := os.ReadFile(one)
	b2, _ := os.ReadFile(two)
	if string(b1) != "one" || string(b2) != "two" {
		t.Fatalf("contents %q %q", b1, b2)
	}
	st, err := os.Stat(one)
	if err != nil || st.Mode().Perm()&0o100 == 0 {
		t.Fatalf("mode %v %v", st, err)
	}
}

func TestUndoBreaksHardLinksBeforeRestoringDistinctPermissions(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	if err := os.WriteFile(filepath.Join(dir, "a"), []byte("same"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "b"), []byte("same"), 0o644); err != nil {
		t.Fatal(err)
	}
	cp, err := code.CreateCheckpoint(ctx, dir, "hard links")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "b")); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(filepath.Join(dir, "a"), filepath.Join(dir, "b")); err != nil {
		t.Skipf("hard links unavailable: %v", err)
	}
	if err := code.UndoCheckpoint(ctx, dir, cp.ID); err != nil {
		t.Fatal(err)
	}
	ai, err := os.Stat(filepath.Join(dir, "a"))
	if err != nil {
		t.Fatal(err)
	}
	bi, err := os.Stat(filepath.Join(dir, "b"))
	if err != nil {
		t.Fatal(err)
	}
	if os.SameFile(ai, bi) {
		t.Fatal("undo left checkpoint files hard-linked")
	}
	if ai.Mode().Perm() != 0o600 || bi.Mode().Perm() != 0o644 {
		t.Fatalf("modes %o %o", ai.Mode().Perm(), bi.Mode().Perm())
	}
}

func TestUndoRestoresRecordedPrivatePermissions(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	path := filepath.Join(dir, "private")
	if err := os.WriteFile(path, []byte("one"), 0o600); err != nil {
		t.Fatal(err)
	}
	cp, err := code.CreateCheckpoint(ctx, dir, "private")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o666); err != nil {
		t.Fatal(err)
	}
	if err := code.UndoCheckpoint(ctx, dir, cp.ID); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("permissions %o", st.Mode().Perm())
	}
}

func TestUndoConflictPreflightDoesNotPartiallyRestore(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	if err := os.WriteFile(filepath.Join(dir, "a"), []byte("a-before"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "b"), []byte("b-before"), 0o600); err != nil {
		t.Fatal(err)
	}
	cp, err := code.CreateCheckpoint(ctx, dir, "preflight")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "a"), []byte("a-after"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "b")); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "b", "nested"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "b", "nested", "x"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := code.UndoCheckpoint(ctx, dir, cp.ID); err == nil {
		t.Fatal("undo unexpectedly succeeded")
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "a")); string(b) != "a-after" {
		t.Fatalf("a changed before conflict error: %q", b)
	}
}

func TestUndoSkipsUnchangedFileInProtectedDirectory(t *testing.T) {
	dir := canonicalPath(t, t.TempDir())
	git(t, dir, "init")
	sub := filepath.Join(dir, "protected")
	if err := os.Mkdir(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sub, "a"), []byte("same"), 0o600); err != nil {
		t.Fatal(err)
	}
	cp, err := code.CreateCheckpoint(ctx, dir, "protected")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(sub, "a"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(sub, 0o555); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(sub, 0o755)
	if err := code.UndoCheckpoint(ctx, dir, cp.ID); err != nil {
		t.Fatal(err)
	}
}
