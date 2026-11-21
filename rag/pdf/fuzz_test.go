package pdf

import "testing"

func FuzzToUnicodeCMap(f *testing.F) {
	f.Add([]byte("1 begincodespacerange <0000> <FFFF> endcodespacerange 1 beginbfchar <0041> <0061> endbfchar"), []byte{0x00, 0x41})
	f.Add([]byte("1 begincodespacerange <> <> endcodespacerange 1 beginbfchar <41> <0058> endbfchar"), []byte("AB"))
	f.Add([]byte("2 beginbfrange <0041> <0043> <0061> <0050> <0051> [<0078> <D83DDC4D>] endbfrange"), []byte{0x00, 0x42, 0x00, 0x51})
	f.Add([]byte("% comment\n<<>><zzzz>["), []byte{0xff, 0x00})

	f.Fuzz(func(t *testing.T, cmap, raw []byte) {
		if len(cmap) > 16<<10 || len(raw) > 4<<10 {
			return
		}
		cm := parseToUnicode(cmap)
		_ = cm.decode(string(raw), 1)
		_ = cm.decode(string(raw), 2)
		_ = cm.decode(string(raw), 0)
	})
}

func FuzzExtract(f *testing.F) {
	f.Add([]byte("%PDF-1.4\n%%EOF"))
	f.Add([]byte("not a pdf"))
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 64<<10 {
			return
		}
		_, _ = Extract(data)
	})
}
