package prebuilt

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/tool"
)

// ToolCacheConfig configures ToolCache.
type ToolCacheConfig struct {
	// Cache stores serialized tool results (nil creates an in-memory LRU
	// cache bounded by MaxEntries, default 256).
	Cache kernel.Cache
	// MaxEntries bounds the default in-memory cache when Cache is nil.
	MaxEntries int
	// TTL bounds how long cached tool results remain valid (default 5 min).
	TTL time.Duration
	// Tools restricts caching to matching tool name globs (empty = all
	// eligible tools).
	Tools []string
	// IncludeNonReadOnly allows caching non-read-only tools matched by
	// Tools (by default only tool.EffectReadOnly tools are cached).
	IncludeNonReadOnly bool
}

// ToolCache caches successful tool results by (tool name, canonical JSON
// input) with a TTL, avoiding redundant calls to slow or expensive read-only
// tools across turns and threads. Error results (IsError) are never cached.
func ToolCache(cfg ToolCacheConfig) agentkit.Middleware {
	if cfg.Cache == nil {
		n := cfg.MaxEntries
		if n <= 0 {
			n = 256
		}
		cfg.Cache = kernel.NewMemoryCache(n)
	}
	if cfg.TTL <= 0 {
		cfg.TTL = 5 * time.Minute
	}
	return &toolCacheMW{cfg: cfg}
}

type toolCacheMW struct{ cfg ToolCacheConfig }

func (*toolCacheMW) Name() string { return "tool_cache" }

func (m *toolCacheMW) eligible(c *agentkit.ToolCall) bool {
	if len(m.cfg.Tools) > 0 && !matchGlob(m.cfg.Tools, c.Name) {
		return false
	}
	if !m.cfg.IncludeNonReadOnly && c.Tool != nil && c.Tool.Spec().Effect != tool.EffectReadOnly {
		return false
	}
	return true
}

func toolCacheKey(name string, input json.RawMessage) string {
	var v any
	canon := input
	if len(input) == 0 {
		canon = json.RawMessage(`{}`)
	} else if json.Unmarshal(input, &v) == nil {
		if b, err := json.Marshal(v); err == nil {
			canon = b
		}
	}
	h := sha256.New()
	_, _ = h.Write([]byte(name))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(canon)
	return "toolcache:" + hex.EncodeToString(h.Sum(nil))
}

func (m *toolCacheMW) WrapToolCall(ctx context.Context, c *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
	if !m.eligible(c) {
		return next(ctx, c)
	}
	key := toolCacheKey(c.Name, c.Input)
	if raw, ok, err := m.cfg.Cache.Get(ctx, key); err == nil && ok {
		var res tool.Result
		if json.Unmarshal(raw, &res) == nil {
			agentkit.EmitNote(ctx, agentkit.Note{
				Middleware: m.Name(),
				Hook:       "wrap_tool_call",
				Note:       "cache hit: " + c.Name,
			})
			return res, nil
		}
	}
	res, err := next(ctx, c)
	if err != nil || res.IsError {
		return res, err
	}
	if raw, merr := json.Marshal(res); merr == nil {
		_ = m.cfg.Cache.Put(ctx, key, raw, m.cfg.TTL)
	}
	return res, nil
}
