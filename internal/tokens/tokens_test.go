package tokens

import (
	"testing"

	"github.com/threads3/framework/schema"
)

func TestEstimates(t *testing.T) {
	if got := Text("abcdefgh"); got != 2 {
		t.Fatalf("ascii: %d", got)
	}
	if got := Text("你好世界"); got != 4 {
		t.Fatalf("cjk: %d", got)
	}
	msgs := []schema.Message{{Content: []schema.Block{{Type: schema.BlockText, Text: "abcd"}, {Type: schema.BlockImage}}}}
	if got := Messages(msgs); got != 1501 {
		t.Fatalf("messages: %d", got)
	}
	if got := Tool("read", "", []byte(`{}`)); got != 1+0+0+8 {
		t.Fatalf("tool: %d", got)
	}
}
