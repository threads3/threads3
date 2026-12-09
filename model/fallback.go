package model

import (
	"fmt"

	"github.com/threads3/threads3/internal/tokens"
	"github.com/threads3/threads3/schema"
)

// Unusable reports why m cannot serve req ("" = it can): media it does
// not accept, tools without tool use, an estimated input (est tokens; <0 =
// estimate it here) beyond its context. The one rule every fallback chain
// uses to skip a candidate (the engine's chain, agent model fallback middleware).
func Unusable(m Model, req *Request, est int64) string {
	caps := m.Capabilities()
	for _, mr := range req.Messages {
		if unsupported := unsupportedMedia(caps, mr.Content); unsupported != "" {
			return unsupported
		}
	}
	if len(req.Tools) > 0 && !caps.Tools {
		return "no tool use"
	}
	if req.ResponseFormat != nil && !caps.StructuredOutput {
		return "no structured output"
	}
	if req.Thinking != nil && !caps.Thinking {
		return "no thinking"
	}
	if caps.MaxContext > 0 {
		if est < 0 {
			est = tokens.Messages(req.Messages)
		}
		if est > int64(caps.MaxContext) {
			return "context too small"
		}
	}
	return ""
}

// unsupportedMedia searches nested content as well as top-level blocks. Tool
// results are the important nested case: a vision-capable backup cannot help
// if read_file's image is hidden inside a tool_result and the text-only primary
// is allowed to answer without seeing it.
func unsupportedMedia(caps Capabilities, blocks []schema.Block) string {
	for _, b := range blocks {
		if b.IsMedia() && !caps.Accepts(b.Type) {
			return fmt.Sprintf("no %s support", b.Type)
		}
		if unsupported := unsupportedMedia(caps, b.Content); unsupported != "" {
			return unsupported
		}
	}
	return ""
}

// Fallbackable reports whether a failed model call may try the next
// candidate: retryable errors (rate_limited, overloaded, timeouts,
// provider/model unavailable) and capability_missing. Invalid-input and
// auth errors never fall back — they would fail identically or mask a
// misconfiguration.
func Fallbackable(err error) bool {
	if err == nil {
		return false
	}
	return schema.IsRetryable(err) || schema.CodeOf(err) == schema.CodeCapabilityMissing
}
