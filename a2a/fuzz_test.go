package a2a

import (
	"encoding/json"
	"testing"
)

func FuzzDecodeAndPartsToBlocks(f *testing.F) {
	f.Add([]byte(`{"message":{"messageId":"m1","role":"ROLE_USER","parts":[{"text":"hello"}]}}`))
	f.Add([]byte(`{"message":{"messageId":"m2","role":"ROLE_USER","parts":[{"raw":"JVBERi0xLjQ=","mediaType":"application/pdf","filename":"doc.pdf"},{"url":"https://example.com/a.txt"}]}}`))
	f.Add([]byte(`{"jsonrpc":"2.0","id":"1","method":"SendMessage","params":{}}`))
	f.Add([]byte(`{}`))
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 64<<10 {
			return
		}
		var req rpcRequest
		if json.Unmarshal(data, &req) == nil && len(req.Params) > 0 {
			var p SendMessageRequest
			if decode(req.Params, &p) == nil {
				_, _ = partsToBlocks(p.Message.Parts, p.Message.Metadata)
				_ = rendererOffers(p.Message)
			}
		}
		var p SendMessageRequest
		if decode(json.RawMessage(data), &p) == nil {
			_, _ = partsToBlocks(p.Message.Parts, p.Message.Metadata)
			_ = rendererOffers(p.Message)
		}
	})
}
