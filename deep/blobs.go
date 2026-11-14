package deep

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"path"
	"strings"
	"sync"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/backend"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// blobRefPrefix marks a media block whose bytes live in the file backend
// (Block.Ref = "fs:" + path).
const blobRefPrefix = "fs:"

// minOffloadBytes: smaller media stay inline.
const minOffloadBytes = 1 << 10

// blobCacheMax bounds the restored media kept in memory (bytes).
const blobCacheMax = 64 << 20

// blobs offloads and restores media for a filesystem middleware.
type blobs struct {
	b    Backend
	root string

	mu    sync.Mutex
	cache map[string][]byte // path → content
	size  int
}

// newBlobs is nil when offloading is off or would land in agent state.
func newBlobs(cfg FilesystemConfig) *blobs {
	if !cfg.OffloadBinary {
		return nil
	}
	root := cleanPath(cfg.BlobRoot)
	if cfg.BlobRoot == "" {
		root = "/blobs"
	}
	if _, state := backend.Route(cfg.Backend, root).(stateBackend); state {
		return nil
	}
	return &blobs{b: cfg.Backend, root: root, cache: map[string][]byte{}}
}

func (x *blobs) remember(p string, data []byte) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if _, ok := x.cache[p]; ok {
		return
	}
	if x.size+len(data) > blobCacheMax {
		clear(x.cache)
		x.size = 0
	}
	x.cache[p] = data
	x.size += len(data)
}

// offload moves large media of bs (tool results included) to the backend;
// changed reports whether any block moved. A failed write keeps the
// block inline.
func (x *blobs) offload(ctx context.Context, bs []schema.Block) (out []schema.Block, changed bool) {
	out = make([]schema.Block, len(bs))
	copy(out, bs)
	for i := range out {
		b := &out[i]
		if b.Type == schema.BlockToolResult && len(b.Content) > 0 {
			var c bool
			if b.Content, c = x.offload(ctx, b.Content); c {
				changed = true
			}
			continue
		}
		if !b.IsMedia() || len(b.Data) < minOffloadBytes {
			continue
		}
		sum := sha256.Sum256(b.Data)
		p := path.Join(x.root, hex.EncodeToString(sum[:]))
		x.mu.Lock()
		_, known := x.cache[p]
		x.mu.Unlock()
		if !known {
			if err := x.b.Write(ctx, p, b.Data); err != nil {
				continue
			}
			x.remember(p, b.Data)
		}
		b.Data, b.Ref = nil, blobRefPrefix+p
		changed = true
	}
	return out, changed
}

// restore reads offloaded media back (a lost blob becomes a note).
func (x *blobs) restore(ctx context.Context, bs []schema.Block) []schema.Block {
	out := make([]schema.Block, len(bs))
	copy(out, bs)
	for i := range out {
		b := &out[i]
		if b.Type == schema.BlockToolResult && len(b.Content) > 0 {
			b.Content = x.restore(ctx, b.Content)
			continue
		}
		p, ok := strings.CutPrefix(b.Ref, blobRefPrefix)
		if !ok || len(b.Data) > 0 {
			continue
		}
		x.mu.Lock()
		data, hit := x.cache[p]
		x.mu.Unlock()
		if !hit {
			var err error
			if data, err = x.b.Read(ctx, p); err != nil {
				*b = schema.Block{Type: schema.BlockText, Text: "[" + string(b.Type) + " no longer available: " + p + "]"}
				continue
			}
			x.remember(p, data)
		}
		b.Data, b.Ref = data, ""
	}
	return out
}

// BeforeModel moves inline media of stored messages (user input) to the
// backend; the messages are replaced by id.
func (f *filesystem) BeforeModel(ctx context.Context, c *agentkit.Context) error {
	if f.blobs == nil {
		return nil
	}
	var changed []schema.Message
	for _, m := range agentkit.Messages.Shared(c.State) {
		if m.ID == "" {
			continue // cannot be replaced
		}
		if content, ok := f.blobs.offload(ctx, m.Content); ok {
			m.Content = content
			changed = append(changed, m)
		}
	}
	if len(changed) > 0 {
		c.Write(agentkit.Messages.Set(changed))
	}
	return nil
}

// WrapModelCall restores offloaded media in the request.
func (f *filesystem) WrapModelCall(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
	if f.blobs == nil {
		return next(ctx, r)
	}
	cp := *r
	cp.Messages = make([]schema.Message, len(r.Messages))
	for i, m := range r.Messages {
		m.Content = f.blobs.restore(ctx, m.Content)
		cp.Messages[i] = m
	}
	return next(ctx, &cp)
}

// offloadResult moves a tool result's media to the backend.
func (f *filesystem) offloadResult(ctx context.Context, res tool.Result) tool.Result {
	if f.blobs != nil {
		res.Content, _ = f.blobs.offload(ctx, res.Content)
	}
	return res
}

// Hooks: the media hooks only with OffloadBinary (no extra graph node
// otherwise).
func (f *filesystem) Hooks() []string {
	if f.blobs == nil {
		return []string{"wrap_tool_call"}
	}
	return []string{"wrap_tool_call", "before_model", "wrap_model_call"}
}
