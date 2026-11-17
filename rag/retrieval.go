package rag

import (
	"math"
	"strings"
	"unicode"
)

// Retrieval atoms: tokenization and scoring with no storage behind them,
// for hosts that keep their own index (the platform's knowledge bases).

// Tokenize splits CJK runs into character bigrams (a lone character is
// kept as a unigram) and Latin letters/digits into lowercase words — the
// keyword terms of BM25.
func Tokenize(s string) []string {
	var toks []string
	var word, cjk []rune
	flushWord := func() {
		if len(word) > 0 {
			toks = append(toks, strings.ToLower(string(word)))
			word = word[:0]
		}
	}
	flushCJK := func() {
		switch {
		case len(cjk) == 1:
			toks = append(toks, string(cjk))
		case len(cjk) > 1:
			for i := 0; i+1 < len(cjk); i++ {
				toks = append(toks, string(cjk[i:i+2]))
			}
		}
		cjk = cjk[:0]
	}
	for _, r := range s {
		switch {
		case IsCJK(r):
			flushWord()
			cjk = append(cjk, r)
		case unicode.IsLetter(r) || unicode.IsDigit(r):
			flushCJK()
			word = append(word, r)
		default:
			flushWord()
			flushCJK()
		}
	}
	flushWord()
	flushCJK()
	return toks
}

// IsCJK reports a Han, kana or Hangul rune.
func IsCJK(r rune) bool {
	return unicode.Is(unicode.Han, r) || unicode.Is(unicode.Hiragana, r) ||
		unicode.Is(unicode.Katakana, r) || unicode.Is(unicode.Hangul, r)
}

// BM25 parameters.
const (
	BM25K1 = 1.2
	BM25B  = 0.75
)

// BM25IDF is a term's inverse document frequency in a corpus of n
// documents, df of which contain it.
func BM25IDF(n, df float64) float64 { return math.Log(1 + (n-df+0.5)/(df+0.5)) }

// BM25Term is one term's contribution to a document's score: tf
// occurrences in a document of length terms, avg the corpus' mean length.
func BM25Term(idf, tf, length, avg float64) float64 {
	if avg == 0 {
		avg = 1
	}
	return idf * tf * (BM25K1 + 1) / (tf + BM25K1*(1-BM25B+BM25B*length/avg))
}

// BM25Max is the score bound of a query: every distinct term's idf at
// saturation — the normalizer of keyword scores (WeightedFusion).
func BM25Max(terms []string, n float64, df func(term string) float64) float64 {
	var max float64
	seen := map[string]bool{}
	for _, t := range terms {
		if !seen[t] {
			seen[t] = true
			max += BM25IDF(n, df(t)) * (BM25K1 + 1)
		}
	}
	return max
}

// RRFK is the reciprocal-rank-fusion constant.
const RRFK = 60

// RRF is one ranking's reciprocal-rank contribution at rank (0-based).
func RRF(rank int) float64 { return 1 / float64(RRFK+rank+1) }

// WeightedFusion fuses a cosine score with a keyword score normalized by
// the query's bound (absolute evidence: sharing one rare term no longer
// scores like a full match): w·sem + (1−w)·min(kw/max, 1).
func WeightedFusion(sem, kw, max, w float64) float64 {
	kn := 0.0
	if max > 0 {
		kn = math.Min(kw/max, 1)
	}
	if sem < 0 {
		sem = 0
	}
	return w*sem + (1-w)*kn
}

// Rank metrics of a retrieval eval: rank is the 1-based position of the
// first expected hit (0 = not found).

// HitAt reports a hit within the first k.
func HitAt(rank, k int) bool { return rank > 0 && rank <= k }

// ReciprocalRank is 1/rank (0 when not found); its mean is MRR.
func ReciprocalRank(rank int) float64 {
	if rank <= 0 {
		return 0
	}
	return 1 / float64(rank)
}
