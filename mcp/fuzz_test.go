package mcp

import (
	"encoding/json"
	"testing"
)

func FuzzMapCallResultAndRPCMessage(f *testing.F) {
	f.Add([]byte(`{"content":[{"type":"text","text":"hello"}],"isError":false}`))
	f.Add([]byte(`{"content":[{"type":"image","data":"AQID","mimeType":"image/png"},{"type":"resource","resource":{"uri":"file:///a","text":"x"}}],"structuredContent":{"ok":true}}`))
	f.Add([]byte(`{"resultType":"input_required"}`))
	f.Add([]byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32022,"message":"unsupported","data":{"supported":["2026-07-28"]}}}`))
	f.Add([]byte(`{}`))
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 64<<10 {
			return
		}
		_, _ = mapCallResult("fuzz", json.RawMessage(data))
		var msg rpcMessage
		if json.Unmarshal(data, &msg) == nil && msg.Error != nil {
			_ = msg.Error.Error()
			_ = msg.Error.supportedVersions()
			_ = isModernError(msg.Error.Code)
		}
	})
}
