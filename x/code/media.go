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
	base, err := filepath.EvalSymlinks(workdir)
	if err != nil {
		return "", nil, err
	}
	var kept []string
	var blocks []schema.Block
	for _, tok := range strings.Fields(input) {
		if !strings.HasPrefix(tok, "@") || len(tok) == 1 {
			kept = append(kept, tok)
			continue
		}
		rel := strings.TrimPrefix(tok, "@")
		p := filepath.Join(base, filepath.FromSlash(rel))
		resolved, err := filepath.EvalSymlinks(p)
		if err != nil || resolved != p && !strings.HasPrefix(resolved, base+string(filepath.Separator)) {
			kept = append(kept, tok)
			continue
		}
		if resolved != base && !strings.HasPrefix(resolved, base+string(filepath.Separator)) {
			return "", nil, fmt.Errorf("file reference %q escapes workspace", rel)
		}
		data, err := os.ReadFile(resolved)
		if err != nil || len(data) == 0 || len(data) > MaxImageRefBytes {
			kept = append(kept, tok)
			continue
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
