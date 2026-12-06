package code

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/threads3/threads3/backend"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

// workspaceArchive writes compacted transcripts inside the coding workspace
// and returns a workdir-relative reference the coding file dialect can read.
func workspaceArchive(workdir string) func(context.Context, string, []schema.Message) (string, []log.Entry, error) {
	files := backend.Filesystem(workdir)
	return func(ctx context.Context, name string, msgs []schema.Message) (string, []log.Entry, error) {
		sum := sha256.Sum256([]byte(name))
		p := "conversation_history/" + hex.EncodeToString(sum[:8]) + ".json"
		data, err := json.MarshalIndent(msgs, "", "  ")
		if err != nil {
			return "", nil, err
		}
		return p, nil, files.Write(ctx, p, data)
	}
}
