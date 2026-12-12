package code

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"testing"
)

func TestUnchangedCheckpointBlobDoesNotBufferLargeReplacement(t *testing.T) {
	dir := t.TempDir()
	init := exec.Command("git", "init")
	init.Dir = dir
	if out, err := init.CombinedOutput(); err != nil {
		t.Fatalf("git init: %v: %s", err, out)
	}
	ctx := context.Background()
	checkpointData := bytes.Repeat([]byte{'c'}, 8<<20)
	checkpointOID, err := hashObjectBytes(ctx, dir, checkpointData)
	if err != nil {
		t.Fatal(err)
	}
	large := bytes.Repeat([]byte{'c'}, 8<<20)
	large[len(large)-1] = 'x'
	if err := os.WriteFile(filepath.Join(dir, "generated.bin"), large, 0o600); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	// The allocation assertion is about work performed inside one synchronous
	// helper call. Disable the collector briefly so a large pre-fix read cannot
	// hide behind a concurrent collection before the second MemStats sample.
	oldGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(oldGC)
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	unchanged, err := unchangedCheckpointBlob(ctx, dir, root, "generated.bin", checkpointOID, false, false, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if unchanged {
		t.Fatal("large replacement unexpectedly matched checkpoint blob")
	}
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	var delta uint64
	if after.Alloc > before.Alloc {
		delta = after.Alloc - before.Alloc
	}
	if delta > 1<<20 {
		t.Fatalf("comparison buffered replacement: allocated %d bytes", delta)
	}
}

func TestCheckpointRefsExactPortableShape(t *testing.T) {
	commit, index, meta, err := CheckpointRefs("0123456789abcdef01234567")
	if err != nil {
		t.Fatal(err)
	}
	prefix := "refs/worktree/threads3/checkpoints/0123456789abcdef01234567"
	if commit != prefix || index != prefix+"-index" || meta != prefix+"-meta" {
		t.Fatalf("checkpoint refs = %q %q %q", commit, index, meta)
	}
	if _, _, _, err := CheckpointRefs("../bad"); err == nil {
		t.Fatal("malformed checkpoint id accepted")
	}
}
