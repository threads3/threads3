package clip

import "testing"

func TestClip(t *testing.T) {
	if Runes("你好世界", 2) != "你好" || Ellipsis("你好世界", 2) != "你好…" || Ellipsis("ab", 2) != "ab" {
		t.Fatal("runes")
	}
	if Bytes("a你", 2) != "a" || Bytes("abc", 5) != "abc" {
		t.Fatal("bytes")
	}
}
