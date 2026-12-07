package rag

import (
	"context"
	"io/fs"
	"iter"
	"os"
	"path/filepath"
	"strings"
)

// DirectoryLoader loads UTF-8 text-like files below Source.URI. Source.Open is
// unused for directories. Hidden files and common binary extensions are skipped.
type DirectoryLoader struct {
	Extensions []string // lowercase suffixes; default .txt,.md,.markdown
}

// Load implements Loader.
func (l DirectoryLoader) Load(_ context.Context, src Source) iter.Seq2[Document, error] {
	return func(yield func(Document, error) bool) {
		root := src.URI
		root = strings.TrimPrefix(root, "file://")
		exts := l.Extensions
		if len(exts) == 0 {
			exts = []string{".txt", ".md", ".markdown"}
		}
		allowed := map[string]bool{}
		for _, e := range exts {
			allowed[strings.ToLower(e)] = true
		}
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			name := d.Name()
			if strings.HasPrefix(name, ".") && path != root {
				if d.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
			if d.IsDir() {
				return nil
			}
			if d.Type()&os.ModeSymlink != 0 {
				return nil
			}
			if !allowed[strings.ToLower(filepath.Ext(name))] {
				return nil
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			rel, _ := filepath.Rel(root, path)
			meta := map[string]any{"path": filepath.ToSlash(rel)}
			for k, v := range src.Metadata {
				meta[k] = v
			}
			doc := Document{ID: filepath.ToSlash(filepath.Join(root, rel)), Content: string(data), Metadata: meta}
			if !yield(doc, nil) {
				return fs.SkipAll
			}
			return nil
		})
		if err != nil && err != fs.SkipAll {
			yield(Document{}, err)
		}
	}
}
