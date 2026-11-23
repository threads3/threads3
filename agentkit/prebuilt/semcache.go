package prebuilt

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/kernel/kvstore"
	"github.com/threads3/threads3/schema"
)

// SemanticCacheConfig configures SemanticCache.
type SemanticCacheConfig struct {
	// Store backs cached replies (typically created with a kvstore.Index
	// carrying an Embedder for cosine semantic similarity; without an
	// embedder, kvstore falls back to word overlap).
	Store kvstore.Store
	// Namespace partitions cached entries (default ["semantic_cache"]).
	Namespace []string
	// Threshold is the minimum similarity score in (0, 1] required for a
	// cache hit (default 0.92).
	Threshold float64
	// TTL sets item expiry when Store supports TTL (0 = store default).
	TTL time.Duration
	// MaxHistoryMessages restricts cache lookup/storage to conversations
	// with at most this many messages (default 1 = standalone / first-turn
	// questions so multi-turn context is not mis-served).
	MaxHistoryMessages int
}

// SemanticCache caches final plain-text assistant replies in kvstore.Store
// and serves semantically similar future queries without calling the model.
// Replies that propose tool calls are never cached.
func SemanticCache(cfg SemanticCacheConfig) agentkit.Middleware {
	if len(cfg.Namespace) == 0 {
		cfg.Namespace = []string{"semantic_cache"}
	}
	if cfg.Threshold <= 0 {
		cfg.Threshold = 0.92
	}
	if cfg.MaxHistoryMessages <= 0 {
		cfg.MaxHistoryMessages = 1
	}
	return &semCacheMW{cfg: cfg}
}

type semCacheMW struct{ cfg SemanticCacheConfig }

func (*semCacheMW) Name() string { return "semantic_cache" }

func (m *semCacheMW) WrapModelCall(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
	if m.cfg.Store == nil || len(r.Messages) == 0 || len(r.Messages) > m.cfg.MaxHistoryMessages {
		return next(ctx, r)
	}
	last := r.Messages[len(r.Messages)-1]
	if !isUserInput(last) {
		return next(ctx, r)
	}
	query := strings.TrimSpace(agentkit.TextOf(last))
	if query == "" {
		return next(ctx, r)
	}

	items, err := m.cfg.Store.Search(ctx, kvstore.Query{
		Prefix: m.cfg.Namespace,
		Query:  query,
		Limit:  1,
	})
	if err == nil && len(items) > 0 && items[0].Score >= m.cfg.Threshold {
		var cached struct {
			Reply string `json:"reply"`
		}
		if json.Unmarshal(items[0].Value, &cached) == nil && cached.Reply != "" {
			agentkit.EmitNote(ctx, agentkit.Note{
				Middleware: m.Name(),
				Hook:       "wrap_model_call",
				Note:       "semantic cache hit",
			})
			sum := sha256.Sum256([]byte(query + "\x00" + cached.Reply))
			msg := &schema.Message{
				ID:         "semcache-" + hex.EncodeToString(sum[:8]),
				Role:       schema.RoleAssistant,
				Model:      r.Model.Info().Model,
				StopReason: schema.StopEndTurn,
				Content:    []schema.Block{{Type: schema.BlockText, Text: cached.Reply}},
			}
			return &agentkit.ModelResponse{Message: msg}, nil
		}
	}

	resp, err := next(ctx, r)
	if err != nil || resp == nil || resp.Message == nil {
		return resp, err
	}
	if len(agentkit.PendingToolUses([]schema.Message{*resp.Message})) > 0 {
		return resp, nil
	}
	reply := strings.TrimSpace(agentkit.TextOf(*resp.Message))
	if reply == "" {
		return resp, nil
	}
	keyHash := sha256.Sum256([]byte(query))
	key := hex.EncodeToString(keyHash[:16])
	val, _ := json.Marshal(map[string]string{
		"prompt": query,
		"reply":  reply,
	})
	var putOpts []kvstore.PutOption
	putOpts = append(putOpts, kvstore.IndexFields("prompt"))
	if m.cfg.TTL > 0 {
		putOpts = append(putOpts, kvstore.TTL(m.cfg.TTL))
	}
	_ = m.cfg.Store.Put(ctx, m.cfg.Namespace, key, json.RawMessage(val), putOpts...)
	return resp, nil
}
