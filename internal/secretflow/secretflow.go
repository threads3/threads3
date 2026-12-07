// Package secretflow carries resolved secret references through nested tool
// execution so framework observers can redact exact values without learning
// the plaintext themselves.
package secretflow

import (
	"context"
	"encoding/json"

	"github.com/threads3/threads3/vault"
)

type key struct{}

// Key is the context key for []vault.Reference values.
func Key() any { return key{} }

// References returns resolved secret references carried by ctx.
func References(ctx context.Context) []vault.Reference {
	refs, _ := ctx.Value(key{}).([]vault.Reference)
	return append([]vault.Reference(nil), refs...)
}

// RedactJSON redacts ctx's resolved secret values from a JSON input copy.
func RedactJSON(ctx context.Context, input json.RawMessage) json.RawMessage {
	refs := References(ctx)
	if len(refs) == 0 {
		return append(json.RawMessage(nil), input...)
	}
	return vault.RedactJSON(input, refs)
}
