package blob_test

import (
	"bytes"
	"context"
	"io"
	"sync"
	"testing"

	"github.com/threads3/threads3/blob"
	"github.com/threads3/threads3/schema"
)

func TestFSPutOpenStatAndDedupe(t *testing.T) {
	st := blob.Open(t.TempDir())
	ctx := context.Background()
	data := []byte("hello content-addressed blob store")

	ref1, err := st.Put(ctx, data)
	if err != nil {
		t.Fatal(err)
	}
	ref2, err := st.Put(ctx, data)
	if err != nil {
		t.Fatal(err)
	}
	if ref1 != ref2 {
		t.Fatalf("expected identical refs, got %q vs %q", ref1, ref2)
	}

	sz, err := st.Stat(ref1)
	if err != nil || sz != int64(len(data)) {
		t.Fatalf("Stat = %d, %v", sz, err)
	}
	rc, err := st.Open(ref1)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(rc)
	rc.Close()
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("Open = %q, %v", got, err)
	}
}

func TestFSInvalidRefsAndNotFound(t *testing.T) {
	st := blob.Open(t.TempDir())
	for _, bad := range []string{
		"",
		"../etc/passwd",
		"blob:sha256:short",
		"blob:sha256:../../etc/passwd" + string(make([]byte, 44)),
		"blob:md5:0000000000000000000000000000000000000000000000000000000000000000",
	} {
		if _, err := st.Open(bad); schema.CodeOf(err) != schema.CodeInvalidInput {
			t.Errorf("Open(%q): want invalid_input, got %v", bad, err)
		}
		if _, err := st.Stat(bad); schema.CodeOf(err) != schema.CodeInvalidInput {
			t.Errorf("Stat(%q): want invalid_input, got %v", bad, err)
		}
	}
	missing := blob.Prefix + "0000000000000000000000000000000000000000000000000000000000000000"
	if _, err := st.Open(missing); err == nil {
		t.Fatal("expected error for missing blob")
	}
	if _, err := st.Stat(missing); err == nil {
		t.Fatal("expected error for missing blob stat")
	}
}

func TestFSConcurrentPut(t *testing.T) {
	st := blob.Open(t.TempDir())
	ctx := context.Background()
	payload := bytes.Repeat([]byte("concurrent-"), 128)
	var wg sync.WaitGroup
	refs := make([]string, 16)
	errs := make([]error, 16)
	for i := range refs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			refs[i], errs[i] = st.Put(ctx, payload)
		}(i)
	}
	wg.Wait()
	for i := range refs {
		if errs[i] != nil {
			t.Fatalf("goroutine %d: %v", i, errs[i])
		}
		if refs[i] != refs[0] {
			t.Fatalf("ref[%d] = %q, want %q", i, refs[i], refs[0])
		}
	}
}
