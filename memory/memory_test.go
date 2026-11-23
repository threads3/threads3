package memory_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/threads3/threads3/integrations/store/sqlite"
	"github.com/threads3/threads3/memory"
	"github.com/threads3/threads3/schema"
)

func userStore(t *testing.T) *memory.FileStore {
	return memory.NewFileStore(
		filepath.Join(t.TempDir(), "memories.json"), memory.KindUser)
}

func projectStore(t *testing.T) *memory.ProjectStore {
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return memory.NewProjectStore(st, "s")
}

// testStore runs the same contract over both backends.
func testStore(t *testing.T, name string, s memory.Store) {
	t.Helper()
	ctx := context.Background()
	e1, err := s.Add(ctx, memory.Entry{Kind: memory.KindProject,
		Content: "prefers table-driven tests"})
	if err != nil || e1.ID == "" {
		t.Fatalf("%s add: %v %+v", name, err, e1)
	}
	e2, err := s.Add(ctx, memory.Entry{Kind: memory.KindProject,
		Content: "uses golangci-lint"})
	if err != nil {
		t.Fatalf("%s add2: %v", name, err)
	}
	list, err := s.List(ctx, memory.KindProject)
	if err != nil || len(list) != 2 {
		t.Fatalf("%s list: %v %d", name, err, len(list))
	}
	if list[0].CreatedAt.Before(list[1].CreatedAt) {
		t.Fatalf("%s order: not newest first", name)
	}
	hits, err := s.Search(ctx, "golangci", 0)
	if err != nil || len(hits) != 1 || hits[0].ID != e2.ID {
		t.Fatalf("%s search: %v %v", name, err, hits)
	}
	// Scoring: multi-term match outranks single-term.
	_, _ = s.Add(ctx, memory.Entry{Kind: memory.KindProject,
		Content: "lint config prefers tabs"})
	hits, err = s.Search(ctx, "lint prefers", 0)
	if err != nil || len(hits) < 2 || hits[0].Content != "lint config prefers tabs" {
		t.Fatalf("%s scoring: %v %v", name, err, hits)
	}
	if err := s.Delete(ctx, e1.ID); err != nil {
		t.Fatalf("%s delete: %v", name, err)
	}
	list, _ = s.List(ctx, memory.KindProject)
	if len(list) != 2 {
		t.Fatalf("%s after delete: %d", name, len(list))
	}
	if err := s.Delete(ctx, "nope"); schema.CodeOf(err) != schema.CodeNotFound {
		t.Fatalf("%s delete absent: %v", name, err)
	}
	// Validation.
	if _, err := s.Add(ctx, memory.Entry{Kind: "bogus", Content: "x"}); schema.CodeOf(err) != schema.CodeInvalidInput {
		t.Fatalf("%s bad kind: %v", name, err)
	}
	if _, err := s.Add(ctx, memory.Entry{Kind: memory.KindProject,
		Content: "key sk-abc123"}); schema.CodeOf(err) != schema.CodeInvalidInput {
		t.Fatalf("%s secret sk-: %v", name, err)
	}
	if _, err := s.Add(ctx, memory.Entry{Kind: memory.KindProject,
		Content: "aws AKIAIOSFODNN7EXAMPLE"}); schema.CodeOf(err) != schema.CodeInvalidInput {
		t.Fatalf("%s secret AKIA: %v", name, err)
	}
	if _, err := s.Add(ctx, memory.Entry{Kind: memory.KindProject,
		Content: "-----BEGIN RSA PRIVATE KEY-----"}); schema.CodeOf(err) != schema.CodeInvalidInput {
		t.Fatalf("%s secret PEM: %v", name, err)
	}
	big := make([]byte, memory.MaxContent+1)
	for i := range big {
		big[i] = 'x'
	}
	if _, err := s.Add(ctx, memory.Entry{Kind: memory.KindProject,
		Content: string(big)}); schema.CodeOf(err) != schema.CodeInvalidInput {
		t.Fatalf("%s oversize: %v", name, err)
	}
	_ = time.Now
}

func TestProjectStore(t *testing.T) {
	testStore(t, "project", projectStore(t))
}

func TestFileStore(t *testing.T) {
	testStore(t, "file", userStore(t))
}

// TestFileStorePersistence: a reopened file store sees prior entries
// (atomic write durability).
func TestFileStorePersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "memories.json")
	fs1 := memory.NewFileStore(path, memory.KindUser)
	e, err := fs1.Add(context.Background(), memory.Entry{
		Kind: memory.KindUser, Content: "likes dark mode"})
	if err != nil {
		t.Fatal(err)
	}
	fs2 := memory.NewFileStore(path, memory.KindUser)
	list, err := fs2.List(context.Background(), "")
	if err != nil || len(list) != 1 || list[0].ID != e.ID {
		t.Fatalf("reopen: %v %v", err, list)
	}
}

func TestRouter(t *testing.T) {
	r := &memory.Router{Project: projectStore(t), User: userStore(t)}
	ctx := context.Background()
	p, err := r.Add(ctx, memory.Entry{Kind: memory.KindProject, Content: "proj note"})
	if err != nil {
		t.Fatal(err)
	}
	u, err := r.Add(ctx, memory.Entry{Kind: memory.KindUser, Content: "user note"})
	if err != nil {
		t.Fatal(err)
	}
	all, _ := r.List(ctx, "")
	if len(all) != 2 {
		t.Fatalf("router list: %v", all)
	}
	proj, _ := r.List(ctx, memory.KindProject)
	if len(proj) != 1 || proj[0].ID != p.ID {
		t.Fatalf("router project: %v", proj)
	}
	if err := r.Delete(ctx, u.ID); err != nil {
		t.Fatalf("router delete user: %v", err)
	}
	if err := r.Delete(ctx, p.ID); err != nil {
		t.Fatalf("router delete project: %v", err)
	}
}

func TestFileStoreConcurrencyAndCorruptJSON(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "nested", "memories.json")
	fs := memory.NewFileStore(path, memory.KindUser)

	// Missing file lists cleanly as empty.
	if list, err := fs.List(ctx, ""); err != nil || len(list) != 0 {
		t.Fatalf("empty list: %v %v", err, list)
	}

	// Concurrent writers must not lose entries or corrupt the file.
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if _, err := fs.Add(ctx, memory.Entry{Kind: memory.KindUser, Content: fmt.Sprintf("item-%d", i)}); err != nil {
				t.Errorf("concurrent add %d: %v", i, err)
			}
		}(i)
	}
	wg.Wait()
	list, err := fs.List(ctx, "")
	if err != nil || len(list) != 12 {
		t.Fatalf("after concurrent adds: len=%d err=%v", len(list), err)
	}

	// Search limit is respected.
	hits, err := fs.Search(ctx, "item", 3)
	if err != nil || len(hits) != 3 {
		t.Fatalf("search limit 3: len=%d err=%v", len(hits), err)
	}

	// Corrupt JSON surfaces an error rather than silently wiping.
	if err := os.WriteFile(path, []byte("{corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := fs.List(ctx, ""); err == nil {
		t.Fatal("corrupt JSON must return an error")
	}
}
