package rag

import (
	"context"
	"hash/fnv"
	"iter"
	"math"
	"strconv"
	"strings"
	"unicode"
)

// SemanticTransformer groups adjacent paragraphs until their embedding
// similarity drops below Threshold. Size bounds a group in runes (0: 4000).
type SemanticTransformer struct {
	Embedder  Embedder
	Threshold float64 // default 0.55
	Size      int
}

// Transform implements Transformer.
func (t SemanticTransformer) Transform(ctx context.Context, docs iter.Seq2[Document, error]) iter.Seq2[Document, error] {
	return func(yield func(Document, error) bool) {
		for d, err := range docs {
			if err != nil {
				if !yield(Document{}, err) {
					return
				}
				continue
			}
			if t.Embedder == nil {
				if !yield(Document{}, errNoEmbedder) {
					return
				}
				continue
			}
			parts := semanticParagraphs(d.Content)
			if len(parts) < 2 {
				if !yield(d, nil) {
					return
				}
				continue
			}
			vecs, err := t.Embedder.Embed(ctx, parts)
			if err != nil {
				if !yield(Document{}, err) {
					return
				}
				continue
			}
			if len(vecs) != len(parts) {
				if !yield(Document{}, errorString("rag: semantic embedder returned wrong vector count")) {
					return
				}
				continue
			}
			threshold := t.Threshold
			if threshold == 0 {
				threshold = 0.55
			}
			size := t.Size
			if size <= 0 {
				size = 4000
			}
			var groups [][]string
			cur := []string{parts[0]}
			runes := len([]rune(parts[0]))
			for i := 1; i < len(parts); i++ {
				sim := cosine32(vecs[i-1], vecs[i])
				pr := len([]rune(parts[i]))
				if sim < threshold || runes+pr > size {
					groups = append(groups, cur)
					cur, runes = nil, 0
				}
				cur = append(cur, parts[i])
				runes += pr
			}
			groups = append(groups, cur)
			for i, group := range groups {
				out := d
				out.ID = d.ID + "#" + strconv.Itoa(i+1)
				out.Content = strings.Join(group, "\n\n")
				out.Metadata = transformMetadata(d, d.ID, map[string]any{"semantic_chunk": i + 1})
				if !yield(out, nil) {
					return
				}
			}
		}
	}
}

var errNoEmbedder = errorString("rag: semantic transformer needs an embedder")

type errorString string

func (e errorString) Error() string { return string(e) }

func semanticParagraphs(s string) []string {
	var out []string
	for _, p := range strings.Split(strings.ReplaceAll(s, "\r\n", "\n"), "\n\n") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func cosine32(a, b []float32) float64 {
	if len(a) == 0 || len(a) != len(b) {
		return 0
	}
	var dot, aa, bb float64
	for i := range a {
		x, y := float64(a[i]), float64(b[i])
		dot += x * y
		aa += x * x
		bb += y * y
	}
	if aa == 0 || bb == 0 {
		return 0
	}
	return dot / math.Sqrt(aa*bb)
}

// MinHashDedup drops near-duplicate documents in a stream. Threshold is the
// estimated Jaccard similarity at which a document is dropped (default 0.85).
type MinHashDedup struct {
	Threshold    float64
	Permutations int // default 64
	Shingle      int // word shingle size, default 3
}

// Transform implements Transformer.
func (t MinHashDedup) Transform(_ context.Context, docs iter.Seq2[Document, error]) iter.Seq2[Document, error] {
	perms := t.Permutations
	if perms <= 0 {
		perms = 64
	}
	shingle := t.Shingle
	if shingle <= 0 {
		shingle = 3
	}
	threshold := t.Threshold
	if threshold == 0 {
		threshold = 0.85
	}
	type prior struct {
		id  string
		sig []uint64
	}
	var seen []prior
	return func(yield func(Document, error) bool) {
		for d, err := range docs {
			if err != nil {
				if !yield(Document{}, err) {
					return
				}
				continue
			}
			sig := minhash(d.Content, perms, shingle)
			duplicate := ""
			for _, p := range seen {
				if signatureSimilarity(sig, p.sig) >= threshold {
					duplicate = p.id
					break
				}
			}
			if duplicate != "" {
				continue
			}
			seen = append(seen, prior{id: d.ID, sig: sig})
			if !yield(d, nil) {
				return
			}
		}
	}
}

func minhash(s string, perms, shingle int) []uint64 {
	words := strings.FieldsFunc(strings.ToLower(s), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsNumber(r) })
	sig := make([]uint64, perms)
	for i := range sig {
		sig[i] = math.MaxUint64
	}
	if len(words) == 0 {
		return sig
	}
	if len(words) < shingle {
		shingle = len(words)
	}
	for i := 0; i+shingle <= len(words); i++ {
		gram := strings.Join(words[i:i+shingle], " ")
		for p := 0; p < perms; p++ {
			h := fnv.New64a()
			_, _ = h.Write([]byte{byte(p), byte(p >> 8), 0})
			_, _ = h.Write([]byte(gram))
			if v := h.Sum64(); v < sig[p] {
				sig[p] = v
			}
		}
	}
	return sig
}

func signatureSimilarity(a, b []uint64) float64 {
	if len(a) == 0 || len(a) != len(b) {
		return 0
	}
	n := 0
	for i := range a {
		if a[i] == b[i] {
			n++
		}
	}
	return float64(n) / float64(len(a))
}

// CodeTransformer splits source text at top-level blank lines and balanced
// brace boundaries. It is dependency-free; language-specific tree-sitter
// chunking can replace it behind the same interface.
type CodeTransformer struct{ Size int }

// Transform implements Transformer.
func (t CodeTransformer) Transform(_ context.Context, docs iter.Seq2[Document, error]) iter.Seq2[Document, error] {
	return func(yield func(Document, error) bool) {
		for d, err := range docs {
			if err != nil {
				if !yield(Document{}, err) {
					return
				}
				continue
			}
			size := t.Size
			if size <= 0 {
				size = 2000
			}
			lines := strings.Split(strings.ReplaceAll(d.Content, "\r\n", "\n"), "\n")
			var chunks []string
			var cur []string
			depth, runes := 0, 0
			flush := func() {
				if len(cur) > 0 {
					chunks = append(chunks, strings.TrimSpace(strings.Join(cur, "\n")))
					cur = nil
					runes = 0
				}
			}
			for _, line := range lines {
				trim := strings.TrimSpace(line)
				if len(cur) > 0 && ((trim == "" && depth == 0) || runes+len([]rune(line)) > size) {
					flush()
				}
				cur = append(cur, line)
				runes += len([]rune(line)) + 1
				depth += strings.Count(line, "{") - strings.Count(line, "}")
			}
			flush()
			if len(chunks) <= 1 {
				if !yield(d, nil) {
					return
				}
				continue
			}
			for i, text := range chunks {
				if text == "" {
					continue
				}
				out := d
				out.ID = d.ID + "#" + strconv.Itoa(i+1)
				out.Content = text
				out.Metadata = transformMetadata(d, d.ID, map[string]any{"code_chunk": i + 1})
				if !yield(out, nil) {
					return
				}
			}
		}
	}
}
