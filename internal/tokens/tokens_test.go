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

// JSON inputs and schemas are counted in place: like Text, no copy.
func TestBytesCountsWithoutCopying(t *testing.T) {
	in := []byte(`{"q":"你好 world","n":[1,2,3]}`)
	if Bytes(in) != Text(string(in)) {
		t.Fatalf("bytes %d, text %d", Bytes(in), Text(string(in)))
	}
	msgs := []schema.Message{{Content: []schema.Block{{Type: schema.BlockToolUse, ToolName: "echo", Input: in}}}}
	if n := testing.AllocsPerRun(100, func() { Messages(msgs); Tool("echo", "d", in) }); n != 0 {
		t.Fatalf("%v allocations per estimate", n)
	}
}
