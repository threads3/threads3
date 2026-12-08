package main

import (
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/threads3/threads3/assets"
	"github.com/threads3/threads3/evals"
	"github.com/threads3/threads3/improve"
	"github.com/threads3/threads3/log"
)

func TestImproveCLIEndToEnd(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	ctx := context.Background()
	root := t.TempDir()
	logs := filepath.Join(root, "logs")
	assetDir := filepath.Join(root, "assets")
	for _, args := range [][]string{{"init"}, {"config", "user.email", "test@example.com"}, {"config", "user.name", "Test"}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = assetDir
		if args[0] == "init" {
			if err := os.MkdirAll(assetDir, 0o700); err != nil {
				t.Fatal(err)
			}
		}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v %s", args, err, out)
		}
	}
	store, err := assets.NewGitStore(assetDir)
	if err != nil {
		t.Fatal(err)
	}
	base, err := store.Put(ctx, assets.Asset{Kind: "prompt", Name: "support/system", Data: []byte("Answer carefully.\n")}, "base")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Label(ctx, base, "prod"); err != nil {
		t.Fatal(err)
	}
	threads := log.NewJSONL(logs)
	h, err := threads.Create(ctx, log.Header{ID: "support-case", Meta: map[string]string{"agent": "support"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := improve.AppendSignal(ctx, h, improve.Signal{Kind: improve.SignalNegative, Text: "missing grounding"}); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	dataset := filepath.Join(root, "cases.jsonl")
	if err := evals.SaveDataset(dataset, evals.Dataset{Cases: []evals.Case{{ID: "c1", Input: "q", Expected: evals.Expectation{Text: "answer"}}}}); err != nil {
		t.Fatal(err)
	}
	out, errb, code := runCLI("improve", "--store", logs, "--assets", assetDir, "--agent", "support", "--dataset", dataset, "--target", "cat {asset_file} >/dev/null; printf answer", "--publish")
	if code != 0 {
		t.Fatalf("code=%d out=%q err=%q", code, out, errb)
	}
	if !strings.Contains(out, "published 1") {
		t.Fatalf("out %q", out)
	}
	if _, err := store.ResolveLabel(ctx, "prompt", "support/system", "candidate"); err != nil {
		t.Fatal(err)
	}
	reportPath := filepath.Join(root, "report.json")
	out, errb, code = runCLI("improve", "--store", logs, "--assets", assetDir, "--agent", "support", "--output", reportPath)
	if code != 0 || !strings.Contains(out, "proposed 1") {
		t.Fatalf("proposal-only code=%d out=%q err=%q", code, out, errb)
	}
	if st, err := os.Stat(reportPath); err != nil || st.Size() == 0 {
		t.Fatalf("report stat %v %v", st, err)
	}
}

func TestTrainCLIRecordsHighWeightFeedback(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	ctx := context.Background()
	root := t.TempDir()
	logs := filepath.Join(root, "logs")
	assetDir := filepath.Join(root, "assets")
	for _, args := range [][]string{{"init"}, {"config", "user.email", "test@example.com"}, {"config", "user.name", "Test"}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = assetDir
		if args[0] == "init" {
			if err := os.MkdirAll(assetDir, 0o700); err != nil {
				t.Fatal(err)
			}
		}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v %s", args, err, out)
		}
	}
	out, errb, code := runCLI("train", "--store", logs, "--assets", assetDir, "--agent", "support", "--iterations", "1", "--feedback", "prefer concise answers")
	if code != 0 || !strings.Contains(out, "proposed 1") {
		t.Fatalf("code=%d out=%q err=%q", code, out, errb)
	}
	h, err := log.NewJSONL(logs).Open(ctx, "train/support", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	entries, err := log.All(ctx, h)
	if err != nil {
		t.Fatal(err)
	}
	signals := improve.CollectThread("train/support", entries, time.Time{})
	if len(signals) != 1 || signals[0].Weight != 5 || signals[0].Kind != improve.SignalTrainFeedback {
		t.Fatalf("signals %+v", signals)
	}
}

func TestTrainCLIReacceptsExpiredFeedback(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	ctx := context.Background()
	root := t.TempDir()
	logs := filepath.Join(root, "logs")
	assetDir := filepath.Join(root, "assets")
	if err := os.MkdirAll(assetDir, 0o700); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("git", "init")
	cmd.Dir = assetDir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git init: %v %s", err, out)
	}
	threads := log.NewJSONL(logs)
	h, err := threads.Create(ctx, log.Header{ID: "train/support", Meta: map[string]string{"agent": "support", "improve": "train"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := improve.AppendSignal(ctx, h, improve.Signal{Kind: improve.SignalTrainFeedback, Text: "prefer concise answers", Weight: 5, Time: time.Now().Add(-48 * time.Hour)}); err != nil {
		t.Fatal(err)
	}
	_ = h.Close()
	out, errb, code := runCLI("train", "--store", logs, "--assets", assetDir, "--agent", "support", "--iterations", "1", "--since", "1h", "--feedback", "prefer concise answers")
	if code != 0 {
		t.Fatalf("code=%d out=%q err=%q", code, out, errb)
	}
	h, err = threads.Open(ctx, "train/support", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	entries, err := log.All(ctx, h)
	if err != nil {
		t.Fatal(err)
	}
	signals := improve.CollectThread("train/support", entries, time.Time{})
	if len(signals) != 2 {
		t.Fatalf("signals %+v", signals)
	}
}

func TestImproveReportOutputPermissions(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "report.json")
	if err := os.WriteFile(path, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	report := &improve.Report{Agent: "support"}
	if err := writeImproveReport(io.Discard, path, report); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("mode %o", st.Mode().Perm())
	}
}

func TestImproveReportOutputRejectsDirectorySuffix(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "report.json")
	if err := os.WriteFile(path, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	report := &improve.Report{Agent: "support"}
	for _, suffix := range []string{string(os.PathSeparator), string(os.PathSeparator) + "."} {
		if err := writeImproveReport(io.Discard, path+suffix, report); err == nil {
			t.Fatalf("suffix %q succeeded", suffix)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if string(data) != "old" {
			t.Fatalf("suffix %q overwrote report: %q", suffix, data)
		}
	}
}

func TestImproveReportOutputFollowsSymlink(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "target.json")
	if err := os.WriteFile(target, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "report.json")
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	report := &improve.Report{Agent: "support"}
	if err := writeImproveReport(io.Discard, link, report); err != nil {
		t.Fatal(err)
	}
	st, err := os.Lstat(link)
	if err != nil {
		t.Fatal(err)
	}
	if st.Mode()&os.ModeSymlink == 0 {
		t.Fatal("output symlink was replaced")
	}
	data, err := os.ReadFile(target)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"agent": "support"`) {
		t.Fatalf("target content %q", data)
	}
}

func TestImproveReportOutputResolvesDirectorySymlinkDotDot(t *testing.T) {
	root := t.TempDir()
	physical := filepath.Join(root, "physical")
	subdir := filepath.Join(physical, "subdir")
	if err := os.MkdirAll(subdir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join("physical", "subdir"), filepath.Join(root, "link")); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "report.json"), []byte("wrong"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "report-link.json")
	linkTarget := "link" + string(os.PathSeparator) + ".." + string(os.PathSeparator) + "report.json"
	if err := os.Symlink(linkTarget, link); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	report := &improve.Report{Agent: "support"}
	if err := writeImproveReport(io.Discard, link, report); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(physical, "report.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"agent": "support"`) {
		t.Fatalf("physical target content %q", data)
	}
	data, err = os.ReadFile(filepath.Join(root, "report.json"))
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "wrong" {
		t.Fatalf("lexically cleaned sibling was overwritten: %q", data)
	}
}

func TestImproveRollbackCLI(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	ctx := context.Background()
	assetDir := filepath.Join(t.TempDir(), "assets")
	if err := os.MkdirAll(assetDir, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"init"}, {"config", "user.email", "test@example.com"}, {"config", "user.name", "Test"}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = assetDir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v %s", args, err, out)
		}
	}
	store, err := assets.NewGitStore(assetDir)
	if err != nil {
		t.Fatal(err)
	}
	first, err := store.Put(ctx, assets.Asset{Kind: "prompt", Name: "a/b", Data: []byte("one")}, "one")
	if err != nil {
		t.Fatal(err)
	}
	second, err := store.Put(ctx, assets.Asset{Kind: "prompt", Name: "a/b", Data: []byte("two")}, "two")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Label(ctx, second, "prod"); err != nil {
		t.Fatal(err)
	}
	out, errb, code := runCLI("improve", "rollback", "--assets", assetDir, "--kind", "prompt", "--name", "a/b")
	if code != 0 || !strings.Contains(out, first.Version) {
		t.Fatalf("code=%d out=%q err=%q", code, out, errb)
	}
}
