package code

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/threads3/threads3/schema"
)

// MaxImageRefBytes is the largest image a terminal file reference embeds.
const MaxImageRefBytes = 20 << 20

// ExpandMediaRefs extracts @path references to PNG/JPEG/GIF/WebP images.
// The returned text keeps every other token for ExpandFileRefs; image bytes
// become schema image blocks. Paths are confined exactly like ExpandFileRefs.
func ExpandMediaRefs(workdir, input string) (string, []schema.Block, error) {
	var kept []string
	var blocks []schema.Block
	for _, tok := range strings.Fields(input) {
		if !strings.HasPrefix(tok, "@") || len(tok) == 1 {
			kept = append(kept, tok)
			continue
		}
		rel := strings.TrimRight(strings.TrimPrefix(tok, "@"), ".,;:")
		if rel == "" {
			kept = append(kept, tok)
			continue
		}
		resolved, err := resolveWorkspaceFile(workdir, rel)
		if err != nil {
			return "", nil, err
		}
		st, err := os.Stat(resolved)
		if err != nil {
			return "", nil, fmt.Errorf("@%s: %w", rel, err)
		}
		if st.IsDir() {
			kept = append(kept, tok)
			continue
		}
		if st.Size() > MaxImageRefBytes {
			return "", nil, fmt.Errorf("@%s is %d bytes (image limit %d)", rel, st.Size(), MaxImageRefBytes)
		}
		data, err := os.ReadFile(resolved)
		if err != nil {
			return "", nil, fmt.Errorf("@%s: %w", rel, err)
		}
		mt := http.DetectContentType(data)
		if !strings.HasPrefix(mt, "image/") {
			kept = append(kept, tok)
			continue
		}
		blocks = append(blocks, schema.Block{Type: schema.BlockImage, MediaType: mt, Data: data, Name: filepath.Base(resolved)})
	}
	return strings.Join(kept, " "), blocks, nil
}
