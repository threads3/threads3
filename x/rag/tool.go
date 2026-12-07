package rag

import (
	"context"
	"fmt"
	"strings"

	"github.com/threads3/threads3/tool"
)

// ToolConfig configures SearchTool.
type ToolConfig struct {
	Name        string
	Description string
	K           int
	Hybrid      bool
}

type searchIn struct {
	Query string `json:"query" desc:"what to look for, in natural language"`
	K     int    `json:"k,omitempty" desc:"number of passages (default 5, max 20)"`
}

// SearchTool exposes any Retriever as a read-only agent tool. Results are
// numbered and include source/title metadata so a model can cite them.
func SearchTool(retriever Retriever, cfg ToolConfig) tool.Tool {
	if cfg.Name == "" {
		cfg.Name = "search_documents"
	}
	if cfg.Description == "" {
		cfg.Description = "Search the indexed documents and return the most relevant passages with their sources."
	}
	if cfg.K <= 0 {
		cfg.K = 5
	}
	return tool.Typed(tool.Spec{Name: cfg.Name, Version: "1", Description: cfg.Description, Effect: tool.EffectReadOnly},
		func(ctx context.Context, _ tool.Call, in searchIn) (tool.Result, error) {
			if strings.TrimSpace(in.Query) == "" {
				return tool.TextResult("query is empty", true), nil
			}
			k := cfg.K
			if in.K > 0 {
				k = min(in.K, 20)
			}
			hits, err := retriever.Retrieve(ctx, Query{Text: in.Query, TopK: k, Hybrid: cfg.Hybrid})
			if err != nil {
				return tool.TextResult("search failed: "+err.Error(), true), nil
			}
			if len(hits) == 0 {
				return tool.TextResult("no matching passages", false), nil
			}
			return tool.TextResult(FormatHits(hits), false), nil
		})
}

// FormatHits renders retrieval hits as numbered cited passages.
func FormatHits(hits []Hit) string {
	var b strings.Builder
	for i, h := range hits {
		label, _ := h.Document.Metadata["title"].(string)
		if label == "" {
			label = h.Document.ID
		}
		fmt.Fprintf(&b, "[%d] %s", i+1, label)
		if source, _ := h.Document.Metadata["source"].(string); source != "" && source != label {
			fmt.Fprintf(&b, " — %s", source)
		}
		fmt.Fprintf(&b, " (score %.2f)\n%s\n\n", h.Score, h.Document.Content)
	}
	return strings.TrimSpace(b.String())
}
