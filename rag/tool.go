package rag

import (
	"context"
	"fmt"
	"strings"

	"github.com/threads3/threads3/tool"
)

// ToolConfig configures SearchTool.
type ToolConfig struct {
	Name        string // default "search_documents"
	Description string // default: a generic description
	K           int    // default results (default 5, the model may ask for ≤ 20)
	Hybrid      bool   // use SearchHybrid (semantic + BM25 RRF fusion)
}

type searchIn struct {
	Query string `json:"query" desc:"what to look for, in natural language"`
	K     int    `json:"k,omitempty" desc:"number of passages (default 5, max 20)"`
}

// SearchTool is a read-only tool searching ix; passages come back
// numbered with their source so the model can cite them.
func SearchTool(ix *Index, cfg ToolConfig) tool.Tool {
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
			var (
				hits []Hit
				err  error
			)
			if cfg.Hybrid {
				hits, err = ix.SearchHybrid(ctx, in.Query, k, nil)
			} else {
				hits, err = ix.Search(ctx, in.Query, k, nil)
			}
			if err != nil {
				return tool.TextResult("search failed: "+err.Error(), true), nil
			}
			if len(hits) == 0 {
				return tool.TextResult("no matching passages", false), nil
			}
			return tool.TextResult(FormatHits(hits), false), nil
		})
}

// FormatHits renders hits as numbered passages: `[n] title — source (chunk k, score s)`.
func FormatHits(hits []Hit) string {
	var b strings.Builder
	for i, h := range hits {
		label := h.Title
		if label == "" {
			label = h.DocID
		}
		fmt.Fprintf(&b, "[%d] %s", i+1, label)
		if h.Source != "" && h.Source != label {
			fmt.Fprintf(&b, " — %s", h.Source)
		}
		fmt.Fprintf(&b, " (chunk %d, score %.2f)\n%s\n\n", h.N, h.Score, h.Text)
	}
	return strings.TrimSpace(b.String())
}
