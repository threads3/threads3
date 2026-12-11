// Package jsonnum normalizes JSON numbers without changing their numeric
// value. It exists for interface-valued user JSON: decoding with UseNumber
// preserves precision, but JSON Schema integer consumers also accept decimal
// or exponent spellings such as 12.0 and 1e2 that encoding/json cannot put
// directly into an integer struct field.
package jsonnum

import (
	"encoding/json"
	"math"
	"math/big"
	"strconv"
	"strings"
)

// NormalizeIntegers returns v with every json.Number whose mathematical value
// is an integer rewritten in ordinary integer spelling. Maps and slices are
// copied so normalization cannot race with or mutate caller-owned queued
// answers; all other values are left unchanged. The transformation is semantic,
// not merely lexical:
// 12.0 and 1e2 both mean the integer twelve in JSON, while non-integral values
// and very large exponent spellings are preserved verbatim. Large exact
// integers remain exact because json.Number is never converted through
// float64.
func NormalizeIntegers(v any) any {
	switch x := v.(type) {
	case json.Number:
		return normalizeNumber(x)
	case map[string]any:
		out := make(map[string]any, len(x))
		for key, value := range x {
			out[key] = NormalizeIntegers(value)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, value := range x {
			out[i] = NormalizeIntegers(value)
		}
		return out
	default:
		return v
	}
}

func normalizeNumber(n json.Number) json.Number {
	text := n.String()
	if !smallExponent(text) {
		return n
	}
	rat, ok := new(big.Rat).SetString(text)
	if !ok || !rat.IsInt() {
		return n
	}
	return json.Number(rat.Num().String())
}

// smallExponent prevents a tiny input such as 1e1000000000 from expanding
// into an enormous big.Int while normalizing. Such a value cannot fit any Go
// integer field supported by tool.Typed anyway, so preserving its original
// spelling still produces the correct rejection there. The bound is generous
// for int64 while keeping normalization proportional to the input size.
func smallExponent(text string) bool {
	i := strings.IndexAny(text, "eE")
	if i < 0 {
		return true
	}
	exp, err := strconv.Atoi(text[i+1:])
	if err != nil {
		return false
	}
	if exp < 0 {
		if exp == math.MinInt {
			return false
		}
		exp = -exp
	}
	return exp <= 32
}
