package patchapply

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/threads3/threads3/tools/coding"
)

type blockingDeleteBackend struct{ deletes int }

func (b *blockingDeleteBackend) Read(context.Context, string) ([]byte, error) { return nil, nil }
func (b *blockingDeleteBackend) Write(context.Context, string, []byte) error  { return nil }
func (b *blockingDeleteBackend) Delete(ctx context.Context, _ string) error {
	b.deletes++
	<-ctx.Done()
	return ctx.Err()
}

func TestRollbackStopsRemainingRestoresAfterDeadline(t *testing.T) {
	b := &blockingDeleteBackend{}
	states := map[string]fileState{
		"/one": {},
		"/two": {},
	}
	applied := []coding.PatchChange{{Path: "/one", Delete: true}, {Path: "/two", Delete: true}}
	err := rollbackWithTimeout(context.Background(), b, states, applied, func(p string) string { return p }, 10*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "stop remaining restores") {
		t.Fatalf("rollback error: %v", err)
	}
	if b.deletes != 1 {
		t.Fatalf("delete calls after deadline = %d, want 1", b.deletes)
	}
}
