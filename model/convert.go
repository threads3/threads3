package model

import (
	"encoding/json"
	"strings"

	"github.com/threads3/threads3/schema"
)

// WireProtocol names the provider wire format that produced or consumes a
// thinking block. It is deliberately more specific than a vendor or cloud
// host: Vertex can serve both Anthropic and Gemini protocols, while OpenAI
// chat and Responses carry different reasoning state.
type WireProtocol string

const (
	WireAnthropic      WireProtocol = "anthropic"
	WireOpenAIChat     WireProtocol = "openai-chat"
	WireOpenAIResponse WireProtocol = "openai-responses"
	WireGemini         WireProtocol = "gemini"
)

// ThinkingProtocolKey records the wire protocol of a model-generated
// reasoning block. It is threads3 metadata and is never sent to providers.
const ThinkingProtocolKey = "threads3.thinking_protocol"

// ForeignThinkingOption is the Request.Options key selecting conversion of
// reasoning created for another wire protocol: "drop" (default) or "text".
const ForeignThinkingOption = "threads3.foreign_thinking"

// TagThinking annotates a reasoning block with the protocol that produced
// it. Redacted thinking is protocol state too.
func TagThinking(b *schema.Block, p WireProtocol) {
	if b.ProviderMeta == nil {
		b.ProviderMeta = map[string]json.RawMessage{}
	}
	raw, _ := json.Marshal(string(p))
	b.ProviderMeta[ThinkingProtocolKey] = raw
}

// TagMessageThinking annotates every reasoning block in msg.
func TagMessageThinking(msg *schema.Message, p WireProtocol) {
	if msg == nil {
		return
	}
	for i := range msg.Content {
		if msg.Content[i].Type == schema.BlockThinking || msg.Content[i].Type == schema.BlockRedactedThinking {
			TagThinking(&msg.Content[i], p)
		}
	}
}

func thinkingProtocol(b schema.Block, provider string) WireProtocol {
	if raw := b.ProviderMeta[ThinkingProtocolKey]; len(raw) > 0 {
		var s string
		if json.Unmarshal(raw, &s) == nil {
			return WireProtocol(s)
		}
	}
	// New persisted assistant messages record their provider. That resolves
	// otherwise ambiguous signed reasoning from older Gemini replies; OpenAI
	// chat and Responses still need their explicit protocol metadata.
	if b.Signature != "" && strings.EqualFold(provider, "gemini") {
		return WireGemini
	}
	if b.ProviderMeta["openai.reasoning"] != nil {
		return WireOpenAIResponse
	}
	if b.ProviderMeta["gemini.thought_signature"] != nil {
		return WireGemini
	}
	// Legacy Anthropic signatures predate the explicit tag. Bare thinking is
	// ambiguous (notably OpenAI-compatible reasoning_content) and therefore
	// remains unknown rather than being replayed into a signed protocol.
	if b.Signature != "" {
		return WireAnthropic
	}
	return ""
}

func foreignThinkingMode(req *Request) string {
	if req == nil || req.Options == nil {
		return "drop"
	}
	raw, ok := req.Options[ForeignThinkingOption]
	if !ok {
		return "drop"
	}
	var mode string
	if json.Unmarshal(raw, &mode) != nil {
		return "drop"
	}
	return mode
}

func copyMeta(in map[string]json.RawMessage) map[string]json.RawMessage {
	if in == nil {
		return nil
	}
	out := make(map[string]json.RawMessage, len(in))
	for k, v := range in {
		out[k] = append(json.RawMessage(nil), v...)
	}
	return out
}

func copyBlocks(in []schema.Block) []schema.Block {
	out := make([]schema.Block, len(in))
	for i, b := range in {
		out[i] = b
		out[i].Data = append([]byte(nil), b.Data...)
		out[i].Input = append(json.RawMessage(nil), b.Input...)
		out[i].ProviderMeta = copyMeta(b.ProviderMeta)
		out[i].Content = copyBlocks(b.Content)
	}
	return out
}

func stripProtocolState(b *schema.Block) {
	b.Signature = ""
	delete(b.ProviderMeta, ThinkingProtocolKey)
	delete(b.ProviderMeta, "openai.reasoning")
	delete(b.ProviderMeta, "gemini.thought_signature")
	if len(b.ProviderMeta) == 0 {
		b.ProviderMeta = nil
	}
}

func convertForeignThinking(b schema.Block, mode string) (schema.Block, bool) {
	switch b.Type {
	case schema.BlockThinking:
		if mode == "text" && b.Thinking != "" {
			return schema.Block{Type: schema.BlockText, Text: "<foreign-thinking>\n" + b.Thinking + "\n</foreign-thinking>"}, true
		}
	case schema.BlockRedactedThinking:
		// Redacted material has no portable plaintext representation.
	}
	return schema.Block{}, false
}

func mediaAsText(b schema.Block) schema.Block {
	kind := string(b.Type)
	name := b.Name
	if name == "" {
		name = "attachment"
	}
	text := "[" + kind + " attachment omitted for chat completions: " + name
	if b.Ref != "" {
		text += ", ref " + b.Ref
	}
	text += "]"
	return schema.Block{Type: schema.BlockText, Text: text}
}

func convertToolResultMedia(b *schema.Block, target WireProtocol) {
	if target != WireOpenAIChat {
		return
	}
	if b.Type != schema.BlockToolResult {
		return
	}
	for i, c := range b.Content {
		switch c.Type {
		case schema.BlockImage, schema.BlockDocument, schema.BlockAudio, schema.BlockVideo:
			b.Content[i] = mediaAsText(c)
		}
	}
}

// ConvertRequest returns a copy of req whose persisted content is safe for
// target. It never mutates req. Native protocol state is preserved only for
// the matching wire protocol; foreign reasoning is dropped by default, or
// emitted as clearly marked plaintext when Request.Options contains
// threads3.foreign_thinking="text". Chat-completions targets additionally
// replace tool-result media with a textual attachment reference.
func ConvertRequest(req *Request, target WireProtocol) *Request {
	if req == nil {
		return nil
	}
	cp := *req
	cp.Messages = make([]schema.Message, len(req.Messages))
	mode := foreignThinkingMode(req)
	for i, m := range req.Messages {
		cp.Messages[i] = m
		blocks := copyBlocks(m.Content)
		out := blocks[:0]
		for _, b := range blocks {
			if b.Type == schema.BlockThinking || b.Type == schema.BlockRedactedThinking {
				source := thinkingProtocol(b, m.Provider)
				foreign := source != "" && source != target
				if source == "" && (target == WireAnthropic || target == WireGemini) {
					foreign = true
				}
				if foreign {
					if nb, keep := convertForeignThinking(b, mode); keep {
						out = append(out, nb)
					}
					continue
				}
				if source != target {
					stripProtocolState(&b)
				}
			}
			convertToolResultMedia(&b, target)
			out = append(out, b)
		}
		cp.Messages[i].Content = out
	}
	cp.Tools = append([]ToolDef(nil), req.Tools...)
	for i := range cp.Tools {
		cp.Tools[i].InputSchema = append(json.RawMessage(nil), cp.Tools[i].InputSchema...)
	}
	return &cp
}
