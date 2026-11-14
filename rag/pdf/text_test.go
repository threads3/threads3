package pdf

import (
	"testing"
	"time"
)

func TestToUnicodeCMapParsing(t *testing.T) {
	cm := parseToUnicode([]byte(`/CIDInit /ProcSet findresource begin 12 dict begin begincmap
1 begincodespacerange <0000> <FFFF> endcodespacerange
2 beginbfchar <0003> <0020> <0010> <D83DDE00> endbfchar
3 beginbfrange <0041> <0043> <0061> <0050> <0051> [<0078> <D83DDC4D>] <0060> <0061> <4E00> endbfrange
endcmap`))
	if got := cm.decode("\x00\x03\x00\x10\x00\x41\x00\x43\x00\x50\x00\x51\x00\x60\x00\x61", 2); got != " 😀ac"+"x👍一丁" {
		t.Fatalf("decode: %q", got)
	}
	// one-byte codespace
	one := parseToUnicode([]byte(`1 begincodespacerange <00> <FF> endcodespacerange 1 beginbfchar <41> <0058> endbfchar`))
	if got := one.decode("AAB", 1); got != "XX" {
		t.Fatalf("one-byte: %q", got)
	}
	// mixed codespaces pick the length by range
	mixed := parseToUnicode([]byte(`2 begincodespacerange <00> <7F> <8000> <FFFF> endcodespacerange 2 beginbfchar <41> <0041> <8001> <4E2D> endbfchar`))
	if got := mixed.decode("A\x80\x01A", 1); got != "A中A" {
		t.Fatalf("mixed: %q", got)
	}
	// a malformed CMap (empty codespace bounds) must not stall decoding
	bad := parseToUnicode([]byte(`1 begincodespacerange <> <> endcodespacerange 1 beginbfchar <41> <0058> endbfchar`))
	done := make(chan string, 1)
	go func() { done <- bad.decode("AB", 0) }()
	select {
	case got := <-done:
		if got != "X" {
			t.Fatalf("malformed cmap: %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("decode stalled on a malformed CMap")
	}
}
