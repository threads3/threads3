package memory

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/threads3/framework/internal/id"
	"github.com/threads3/framework/schema"
)

// FileStore persists memory entries in a single JSON file guarded by a
// per-write file lock and written atomically (temp + rename). Used for
// user-level memory under the config dir.
type FileStore struct {
	path string
	kind string
}

// NewFileStore opens a file-backed Store at path for entries of kind
// (typically KindUser).
func NewFileStore(path, kind string) *FileStore {
	return &FileStore{path: path, kind: kind}
}

func (f *FileStore) load() ([]Entry, error) {
	b, err := os.ReadFile(f.path)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var entries []Entry
	if err := json.Unmarshal(b, &entries); err != nil {
		return nil, err
	}
	return entries, nil
}

func (f *FileStore) save(entries []Entry) error {
	if err := os.MkdirAll(filepath.Dir(f.path), 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(entries, "", "  ")
	if err != nil {
		return err
	}
	tmp := f.path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, f.path)
}

// mutate runs fn under the file lock and persists the result.
func (f *FileStore) mutate(fn func([]Entry) ([]Entry, error)) error {
	unlock, err := lockFile(f.path + ".lock")
	if err != nil {
		return err
	}
	defer unlock()
	entries, err := f.load()
	if err != nil {
		return err
	}
	entries, err = fn(entries)
	if err != nil {
		return err
	}
	return f.save(entries)
}

// Add stores e (ID and CreatedAt assigned when empty).
func (f *FileStore) Add(ctx context.Context, e Entry) (Entry, error) {
	if err := Validate(e); err != nil {
		return Entry{}, err
	}
	if e.ID == "" {
		e.ID = id.New("mem")
	}
	if e.CreatedAt.IsZero() {
		e.CreatedAt = time.Now().UTC()
	}
	if e.Kind == "" {
		e.Kind = f.kind
	}
	err := f.mutate(func(entries []Entry) ([]Entry, error) {
		return append(entries, e), nil
	})
	return e, err
}

// List returns entries of a kind ("" = all), newest first.
func (f *FileStore) List(ctx context.Context, kind string) ([]Entry, error) {
	entries, err := f.load()
	if err != nil {
		return nil, err
	}
	var out []Entry
	for _, e := range entries {
		if kind == "" || e.Kind == kind {
			out = append(out, e)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	return out, nil
}

// Delete removes an entry; unknown ids yield not_found.
func (f *FileStore) Delete(ctx context.Context, entryID string) error {
	return f.mutate(func(entries []Entry) ([]Entry, error) {
		for i, e := range entries {
			if e.ID == entryID {
				return append(entries[:i], entries[i+1:]...), nil
			}
		}
		return entries, schema.Errorf(schema.CodeNotFound,
			"memory %s", entryID)
	})
}

// Search returns keyword matches across the file's entries.
func (f *FileStore) Search(ctx context.Context, query string, limit int) ([]Entry, error) {
	all, err := f.List(ctx, "")
	if err != nil {
		return nil, err
	}
	return Search(all, query, limit), nil
}
