package pdf

import (
	"io"
	"strconv"
	"strings"
	"unicode/utf16"

	lpdf "github.com/ledongthuc/pdf"
	"golang.org/x/text/unicode/norm"
)

// This file extracts PDF text with the fonts' /ToUnicode CMaps: Type0 /
// Identity-H fonts (what Chromium, Word and most modern producers embed)
// are glyph ids without it, which is what the library's own plain-text
// extraction returns.

// toUnicode is a parsed /ToUnicode CMap.
type toUnicode struct {
	spaces []codeSpace
	chars  map[uint32]string
	ranges []cmapRange
}

type codeSpace struct {
	n      int
	lo, hi uint32
}

type cmapRange struct {
	n      int
	lo, hi uint32
	dst    []uint16   // base destination (last unit incremented)
	arr    [][]uint16 // array form
}

type cmapTok struct {
	kind byte // 'h' hex, '[' , ']', 'w' word
	hex  []byte
	word string
}

func tokenizeCMap(b []byte) []cmapTok {
	var out []cmapTok
	for i := 0; i < len(b); {
		c := b[i]
		switch {
		case c == '%':
			for i < len(b) && b[i] != '\n' && b[i] != '\r' {
				i++
			}
		case c == '<' && i+1 < len(b) && b[i+1] == '<':
			i += 2
		case c == '>' && i+1 < len(b) && b[i+1] == '>':
			i += 2
		case c == '<':
			j := i + 1
			var h []byte
			for j < len(b) && b[j] != '>' {
				if hexVal(b[j]) >= 0 {
					h = append(h, b[j])
				}
				j++
			}
			if len(h)%2 == 1 {
				h = append(h, '0')
			}
			raw := make([]byte, len(h)/2)
			for k := range raw {
				raw[k] = byte(hexVal(h[2*k])<<4 | hexVal(h[2*k+1]))
			}
			out = append(out, cmapTok{kind: 'h', hex: raw})
			i = j + 1
		case c == '[' || c == ']':
			out = append(out, cmapTok{kind: c})
			i++
		case c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '\f' || c == 0:
			i++
		default:
			j := i
			for j < len(b) && !strings.ContainsRune(" \t\r\n\f<>[]%", rune(b[j])) {
				j++
			}
			if j == i {
				j = i + 1
			}
			out = append(out, cmapTok{kind: 'w', word: string(b[i:j])})
			i = j
		}
	}
	return out
}

func hexVal(c byte) int {
	switch {
	case c >= '0' && c <= '9':
		return int(c - '0')
	case c >= 'a' && c <= 'f':
		return int(c-'a') + 10
	case c >= 'A' && c <= 'F':
		return int(c-'A') + 10
	}
	return -1
}

func beUint(b []byte) uint32 {
	var v uint32
	for _, x := range b {
		v = v<<8 | uint32(x)
	}
	return v
}

func utf16Units(b []byte) []uint16 {
	if len(b) == 1 {
		return []uint16{uint16(b[0])}
	}
	u := make([]uint16, 0, len(b)/2)
	for i := 0; i+1 < len(b); i += 2 {
		u = append(u, uint16(b[i])<<8|uint16(b[i+1]))
	}
	return u
}

// parseToUnicode reads codespacerange, bfchar and bfrange (including the
// array form; destinations are UTF-16BE, surrogate pairs included).
func parseToUnicode(data []byte) *toUnicode {
	t := &toUnicode{chars: map[uint32]string{}}
	toks := tokenizeCMap(data)
	for i := 0; i < len(toks); i++ {
		if toks[i].kind != 'w' {
			continue
		}
		switch toks[i].word {
		case "begincodespacerange":
			for i+2 < len(toks) && toks[i+1].kind == 'h' && toks[i+2].kind == 'h' {
				lo, hi := toks[i+1].hex, toks[i+2].hex
				if len(lo) >= 1 && len(lo) <= 4 {
					t.spaces = append(t.spaces, codeSpace{n: len(lo), lo: beUint(lo), hi: beUint(hi)})
				}
				i += 2
			}
		case "beginbfchar":
			for i+2 < len(toks) && toks[i+1].kind == 'h' && toks[i+2].kind == 'h' {
				t.chars[beUint(toks[i+1].hex)] = string(utf16.Decode(utf16Units(toks[i+2].hex)))
				i += 2
			}
		case "beginbfrange":
			for i+3 < len(toks) && toks[i+1].kind == 'h' && toks[i+2].kind == 'h' {
				r := cmapRange{n: len(toks[i+1].hex), lo: beUint(toks[i+1].hex), hi: beUint(toks[i+2].hex)}
				switch toks[i+3].kind {
				case 'h':
					r.dst = utf16Units(toks[i+3].hex)
					i += 3
				case '[':
					j := i + 4
					for j < len(toks) && toks[j].kind == 'h' {
						r.arr = append(r.arr, utf16Units(toks[j].hex))
						j++
					}
					i = j // at ']'
				default:
					return t
				}
				t.ranges = append(t.ranges, r)
			}
		}
	}
	return t
}

// codeLen returns the byte length of the code starting at s[0].
func (t *toUnicode) codeLen(s string, def int) int {
	if len(t.spaces) == 0 {
		return def
	}
	for n := 1; n <= 4 && n <= len(s); n++ {
		v := beUint([]byte(s[:n]))
		for _, sp := range t.spaces {
			if sp.n == n && v >= sp.lo && v <= sp.hi {
				return n
			}
		}
	}
	return t.spaces[0].n
}

func (t *toUnicode) lookup(code uint32, n int) (string, bool) {
	if s, ok := t.chars[code]; ok {
		return s, true
	}
	for _, r := range t.ranges {
		if r.n != n || code < r.lo || code > r.hi {
			continue
		}
		off := int(code - r.lo)
		if r.arr != nil {
			if off < len(r.arr) {
				return string(utf16.Decode(r.arr[off])), true
			}
			continue
		}
		u := append([]uint16(nil), r.dst...)
		if len(u) > 0 {
			u[len(u)-1] += uint16(off)
		}
		return string(utf16.Decode(u)), true
	}
	return "", false
}

func (t *toUnicode) decode(s string, def int) string {
	var b strings.Builder
	for len(s) > 0 {
		n := t.codeLen(s, def)
		if n < 1 {
			n = 1 // a malformed CMap must never stall the loop
		}
		if n > len(s) {
			n = len(s)
		}
		if r, ok := t.lookup(beUint([]byte(s[:n])), n); ok {
			b.WriteString(r)
		}
		s = s[n:]
	}
	return b.String()
}

// pdfFont decodes the strings shown with one font.
type pdfFont struct {
	cmap *toUnicode
	wide bool // Type0: 2-byte codes unless the CMap says otherwise
	enc  lpdf.TextEncoding
}

func loadFont(v lpdf.Value) *pdfFont {
	f := &pdfFont{wide: v.Key("Subtype").Name() == "Type0"}
	if tu := v.Key("ToUnicode"); tu.Kind() == lpdf.Stream {
		if rc := tu.Reader(); rc != nil {
			data, _ := io.ReadAll(io.LimitReader(rc, 4<<20))
			rc.Close()
			f.cmap = parseToUnicode(data)
		}
	}
	if f.cmap == nil {
		lf := lpdf.Font{V: v}
		f.enc = lf.Encoder()
	}
	return f
}

func (f *pdfFont) decode(s string) string {
	if f == nil {
		return s
	}
	if f.cmap != nil {
		def := 1
		if f.wide {
			def = 2
		}
		return f.cmap.decode(s, def)
	}
	if f.enc != nil {
		return f.enc.Decode(s)
	}
	return s
}

// pageText extracts a page's text in reading order of the content stream:
// a new line starts when the text position moves to another baseline.
func pageText(p lpdf.Page) string {
	res := p.Resources()
	var out textOut
	fonts := map[string]*pdfFont{}
	interp := func(strm lpdf.Value, res lpdf.Value, depth int) {}
	interp = func(strm lpdf.Value, res lpdf.Value, depth int) {
		var cur *pdfFont
		var fs, leading, y float64
		var haveY bool
		lineTo := func(ny float64) {
			if haveY && ny != y {
				out.newline()
			}
			y, haveY = ny, true
		}
		fontOf := func(name string) *pdfFont {
			fv := res.Key("Font").Key(name)
			key := name + "|" + fv.String()
			if f, ok := fonts[key]; ok {
				return f
			}
			f := loadFont(fv)
			fonts[key] = f
			return f
		}
		lpdf.Interpret(strm, func(stk *lpdf.Stack, op string) {
			args := make([]lpdf.Value, stk.Len())
			for i := len(args) - 1; i >= 0; i-- {
				args[i] = stk.Pop()
			}
			num := func(i int) float64 {
				if i < len(args) {
					return args[i].Float64()
				}
				return 0
			}
			switch op {
			case "BT":
				haveY = false
			case "ET":
				out.newline()
			case "Tf":
				if len(args) == 2 {
					cur = fontOf(args[0].Name())
					fs = args[1].Float64()
				}
			case "TL":
				leading = num(0)
			case "TD", "Td":
				if len(args) == 2 {
					if op == "TD" {
						leading = -num(1)
					}
					if num(1) != 0 {
						out.newline()
					} else if fs > 0 && num(0) > 1.2*fs { // a gap wider than any glyph advance
						out.space()
					}
				}
			case "T*":
				out.newline()
			case "Tm":
				if len(args) == 6 {
					lineTo(num(5))
				}
			case "'", "\"":
				out.newline()
				if len(args) > 0 {
					out.write(cur.decode(args[len(args)-1].RawString()))
				}
			case "Tj":
				if len(args) == 1 {
					out.write(cur.decode(args[0].RawString()))
				}
			case "TJ":
				if len(args) == 1 {
					v := args[0]
					for i := 0; i < v.Len(); i++ {
						x := v.Index(i)
						if x.Kind() == lpdf.String {
							out.write(cur.decode(x.RawString()))
						} else if x.Float64() <= -200 {
							out.space()
						}
					}
				}
			case "Do":
				if depth == 0 && len(args) == 1 {
					xo := res.Key("XObject").Key(args[0].Name())
					if xo.Key("Subtype").Name() == "Form" {
						r := xo.Key("Resources")
						if r.IsNull() {
							r = res
						}
						interp(xo, r, depth+1)
						out.newline()
					}
				}
			}
			_ = leading
		})
	}
	if c := p.V.Key("Contents"); !c.IsNull() {
		interp(c, res, 0)
	}
	return strings.TrimSpace(out.String())
}

type textOut struct {
	b strings.Builder
}

func (o *textOut) String() string { return o.b.String() }

func (o *textOut) write(s string) {
	for _, r := range s {
		switch {
		case r == 0 || r == '\ufeff':
		case r >= 0x2E80 && r <= 0x2FDF, r >= 0xF900 && r <= 0xFAFF, r >= 0xFB00 && r <= 0xFB06:
			// Kangxi radicals (⼯ → 工), compatibility ideographs and ligatures (ﬁ → fi)
			o.b.WriteString(norm.NFKC.String(string(r)))
		default:
			o.b.WriteRune(r)
		}
	}
}

func (o *textOut) newline() {
	s := o.b.String()
	if s != "" && !strings.HasSuffix(s, "\n") {
		o.b.WriteByte('\n')
	}
}

func (o *textOut) space() {
	s := o.b.String()
	if s == "" || strings.HasSuffix(s, "\n") || strings.HasSuffix(s, " ") {
		return
	}
	last := []rune(s)[len([]rune(s))-1]
	if isCJK(last) {
		return
	}
	o.b.WriteByte(' ')
}

var _ = strconv.Itoa
