package deep

import (
	"context"
	"errors"
	"fmt"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/log"
)

type filesUpdate struct {
	Files map[string]*FileData `json:"files"`
}

var filesEntry = log.Register[filesUpdate]("deep.files", func(u filesUpdate) error {
	for p := range u.Files {
		if p == "" || cleanPath(p) != p {
			return fmt.Errorf("invalid file path %q", p)
		}
	}
	return nil
})

func fileUpdateEntry(files map[string]*FileData) (log.Entry, error) {
	return filesEntry.New(filesUpdate{Files: files})
}

func projectFiles(entries []log.Entry) (map[string]*FileData, error) {
	out := map[string]*FileData{}
	for _, e := range entries {
		if !filesEntry.Is(e) {
			continue
		}
		u, err := filesEntry.Decode(e)
		if err != nil {
			return nil, err
		}
		for p, f := range u.Files {
			if f == nil {
				delete(out, p)
			} else {
				out[p] = f
			}
		}
	}
	return out, nil
}

func stateEntries(ctx context.Context) []log.Entry {
	rt := agent.RuntimeOf(ctx)
	if rt == nil {
		return nil
	}
	return rt.Entries
}

func writeStateEntries(ctx context.Context, entries ...log.Entry) error {
	if err := agent.WriteEntries(ctx, entries...); err != nil {
		if errors.Is(err, agent.ErrOutsideTool) {
			return errors.New("deep: StateBackend needs an agent tool call")
		}
		return err
	}
	return nil
}

// Files projects the thread's state-backend files.
var Files fileProjection

type fileProjection struct{}

// Get returns path → file data of the state backend in entries.
func (fileProjection) Get(entries []log.Entry) map[string]*FileData {
	files, err := projectFiles(entries)
	if err != nil || files == nil {
		return map[string]*FileData{}
	}
	return files
}
