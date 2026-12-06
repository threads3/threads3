package model

import (
	"encoding/json"
	"testing"

	"github.com/threads3/threads3/schema"
)

func taggedThinking(proto WireProtocol, text string) schema.Block {
	b := schema.Block{Type: schema.BlockThinking, Thinking: text, Signature: "sig"}
	TagThinking(&b, proto)
	return b
}

func TestConvertRequestForeignThinkingDropAndText(t *testing.T) {
	req := &Request{Messages: []schema.Message{{Role: schema.RoleAssistant, Content: []schema.Block{
		taggedThinking(WireAnthropic, "secret"),
		{Type: schema.BlockText, Text: "answer"},
	}}}}
	out := ConvertRequest(req, WireGemini)
	if len(out.Messages[0].Content) != 1 || out.Messages[0].Content[0].Type != schema.BlockText {
		t.Fatalf("foreign signed thinking not dropped: %#v", out.Messages[0].Content)
	}
	if req.Messages[0].Content[0].Signature != "sig" {
		t.Fatal("request mutated")
	}

	req.Options = map[string]json.RawMessage{ForeignThinkingOption: json.RawMessage(`"text"`)}
	out = ConvertRequest(req, WireGemini)
	if len(out.Messages[0].Content) != 2 || out.Messages[0].Content[0].Type != schema.BlockText ||
		out.Messages[0].Content[0].Text == "" || out.Messages[0].Content[0].Signature != "" {
		t.Fatalf("foreign thinking not converted to marked unsigned text: %#v", out.Messages[0].Content)
	}
}

func TestConvertRequestNativeProtocolRoundTrip(t *testing.T) {
	thinking := taggedThinking(WireAnthropic, "native")
	for _, target := range []WireProtocol{WireAnthropic} {
		out := ConvertRequest(&Request{Messages: []schema.Message{{Content: []schema.Block{thinking}}}}, target)
		b := out.Messages[0].Content[0]
		if b.Type != schema.BlockThinking || b.Signature != "sig" || b.ProviderMeta[ThinkingProtocolKey] == nil {
			t.Fatalf("native protocol state not preserved: %#v", b)
		}
	}

	raw, _ := json.Marshal("encrypted")
	openai := schema.Block{Type: schema.BlockThinking, Thinking: "native", ProviderMeta: map[string]json.RawMessage{"openai.reasoning": raw}}
	TagThinking(&openai, WireOpenAIResponse)
	out := ConvertRequest(&Request{Messages: []schema.Message{{Content: []schema.Block{openai}}}}, WireOpenAIResponse)
	if out.Messages[0].Content[0].ProviderMeta["openai.reasoning"] == nil {
		t.Fatal("responses reasoning item dropped")
	}
}

func TestConvertRequestChatToolResultMedia(t *testing.T) {
	req := &Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{
		Type: schema.BlockToolResult, ToolCallID: "c1", Content: []schema.Block{
			{Type: schema.BlockImage, MediaType: "image/png", Data: []byte("x"), Name: "shot.png", Ref: "blob/1"},
		},
	}}}}}
	out := ConvertRequest(req, WireOpenAIChat)
	b := out.Messages[0].Content[0].Content[0]
	if b.Type != schema.BlockText || b.Text == "" || len(b.Data) != 0 {
		t.Fatalf("media not converted for chat: %#v", b)
	}
	if req.Messages[0].Content[0].Content[0].Type != schema.BlockImage {
		t.Fatal("request mutated")
	}

	out = ConvertRequest(req, WireGemini)
	if out.Messages[0].Content[0].Content[0].Type != schema.BlockImage {
		t.Fatal("gemini native media converted")
	}
}

func TestConvertRequestUnknownThinkingDoesNotEnterSignedProtocols(t *testing.T) {
	req := &Request{Messages: []schema.Message{{Content: []schema.Block{{Type: schema.BlockThinking, Thinking: "reasoning_content"}}}}}
	out := ConvertRequest(req, WireAnthropic)
	if len(out.Messages[0].Content) != 0 {
		t.Fatalf("unknown bare thinking leaked to anthropic: %#v", out.Messages[0].Content)
	}
	out = ConvertRequest(req, WireOpenAIChat)
	if len(out.Messages[0].Content) != 1 {
		t.Fatal("same-family/legacy chat thinking should remain for the chat adapter policy")
	}
}
