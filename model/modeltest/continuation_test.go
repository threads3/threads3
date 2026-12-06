package modeltest

import (
	"testing"

	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// TestCrossVendorContinuation is the conversion contract a multi-provider
// conversation relies on: signed reasoning must round-trip only inside its
// own wire protocol and must never be replayed into another vendor.
func TestCrossVendorContinuation(t *testing.T) {
	protocols := []model.WireProtocol{model.WireAnthropic, model.WireOpenAIResponse, model.WireGemini}
	for _, source := range protocols {
		for _, target := range protocols {
			b := schema.Block{Type: schema.BlockThinking, Thinking: "reasoning", Signature: "opaque"}
			model.TagThinking(&b, source)
			req := &model.Request{Messages: []schema.Message{{Role: schema.RoleAssistant, Content: []schema.Block{b}}}}
			out := model.ConvertRequest(req, target)
			if source == target {
				got := out.Messages[0].Content[0]
				if len(out.Messages[0].Content) != 1 || got.Type != schema.BlockThinking || got.Signature != "opaque" {
					t.Errorf("%s→%s native reasoning not preserved: %#v", source, target, out.Messages[0].Content)
				}
			} else if len(out.Messages[0].Content) != 0 {
				t.Errorf("%s→%s foreign reasoning leaked: %#v", source, target, out.Messages[0].Content)
			}
		}
	}
}
