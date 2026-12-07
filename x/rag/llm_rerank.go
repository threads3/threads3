package rag

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// LLMReranker scores hits with a chat model. The model returns a JSON array
// of numbers between 0 and 1 in input order.
type LLMReranker struct {
	Model       model.Model
	Instruction string
}

// Rerank implements Reranker.
func (r LLMReranker) Rerank(ctx context.Context, query string, hits []Hit) ([]Hit, error) {
	if len(hits) == 0 {
		return nil, nil
	}
	if r.Model == nil {
		return nil, errors.New("rag: llm reranker needs a model")
	}
	instruction := r.Instruction
	if instruction == "" {
		instruction = "Score how relevant each passage is to the query."
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s\nQuery: %s\n\n", instruction, query)
	for i, h := range hits {
		fmt.Fprintf(&b, "[%d]\n%s\n\n", i, h.Document.Content)
	}
	b.WriteString("Return only a JSON array of relevance scores in input order.")
	stream, err := r.Model.Stream(ctx, &model.Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: b.String()}}}}})
	if err != nil {
		return nil, err
	}
	defer stream.Close()
	msg, err := model.Collect(stream, nil)
	if err != nil {
		return nil, err
	}
	var scores []float64
	if err := json.Unmarshal([]byte(strings.TrimSpace(schema.Text(msg.Content))), &scores); err != nil {
		return nil, fmt.Errorf("rag: llm reranker response is not a JSON score array: %w", err)
	}
	if len(scores) != len(hits) {
		return nil, fmt.Errorf("rag: llm reranker returned %d scores for %d hits", len(scores), len(hits))
	}
	out := append([]Hit(nil), hits...)
	for i, s := range scores {
		if s < 0 || s > 1 {
			return nil, fmt.Errorf("rag: llm reranker score %v outside [0,1]", s)
		}
		out[i].Score = s
	}
	for i := 0; i < len(out); i++ {
		for j := i + 1; j < len(out); j++ {
			if out[j].Score > out[i].Score {
				out[i], out[j] = out[j], out[i]
			}
		}
	}
	return out, nil
}

var _ Reranker = LLMReranker{}
