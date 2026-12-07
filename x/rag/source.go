package rag

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// FileSource returns a Source streaming path.
func FileSource(path string) Source {
	return Source{
		URI:      filepath.Clean(path),
		Name:     filepath.Base(path),
		Metadata: map[string]any{"source": path},
		Open:     func(context.Context) (io.ReadCloser, error) { return os.Open(path) },
	}
}

// BytesSource returns an in-memory Source. name should carry the format extension.
func BytesSource(name string, data []byte) Source {
	return Source{
		URI:  name,
		Name: name,
		Open: func(context.Context) (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader(string(data))), nil
		},
	}
}
