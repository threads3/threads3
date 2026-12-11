// Package jsonnum normalizes JSON numbers without changing their numeric
// value. It exists for interface-valued user JSON: decoding with UseNumber
// preserves precision, but JSON Schema integer consumers also accept decimal
// or exponent spellings such as 12.0 and 1e2 that encoding/json cannot put
// directly into an integer struct field.
package jsonnum

import (
	"encoding/json"
	"math"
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
	negative := strings.HasPrefix(text, "-")
	unsigned := strings.TrimPrefix(text, "-")
	mantissa := unsigned
	exponent := int64(0)
	if i := strings.IndexAny(unsigned, "eE"); i >= 0 {
		mantissa = unsigned[:i]
		parsed, err := strconv.ParseInt(unsigned[i+1:], 10, 64)
		if err != nil {
			return n
		}
		exponent = parsed
	}
	intPart, fracPart, hasFrac := strings.Cut(mantissa, ".")
	if intPart == "" || !decimalDigits(intPart) || hasFrac && (fracPart == "" || !decimalDigits(fracPart)) {
		return n
	}

	// Work directly on decimal digits rather than big.Rat. Reducing an exact
	// rational costs superlinear work in the number of fractional digits, so a
	// small approval request could keep a worker busy before quota admission.
	// The digit rewrite below is linear in the input and allocates at most the
	// small integer spelling it returns.
	digits := intPart
	if hasFrac {
		digits += fracPart
	}
	significant := strings.TrimLeft(digits, "0")
	if significant == "" {
		// JSON decoding preserves IEEE-754 negative zero in float fields. Keep
		// the sign as "-0" (which both integer and float decoders accept)
		// instead of flattening the operator's approved -0.0 edit to positive 0.
		if negative {
			return json.Number("-0")
		}
		return json.Number("0")
	}

	fracLen := int64(len(fracPart))
	if exponent < math.MinInt64+fracLen {
		return n
	}
	scale := exponent - fracLen
	var integerDigits string
	if scale >= 0 {
		// Integer-valued tool fields are machine-sized, and duplicate comparison
		// does not need to expand enormous exact powers of ten. Capping the
		// expanded spelling prevents a tiny exponent token from causing a large
		// allocation while preserving every integer that can fit an int64.
		if scale > 32 || int64(len(significant))+scale > 32 {
			return n
		}
		integerDigits = significant + strings.Repeat("0", int(scale))
	} else {
		// With a negative decimal scale, a non-zero value is integral exactly
		// when all digits moved after the decimal point are zeros. If the scale
		// consumes every significant digit the value is strictly fractional.
		if scale <= -int64(len(significant)) {
			return n
		}
		zerosNeeded := int(-scale)
		for _, digit := range significant[len(significant)-zerosNeeded:] {
			if digit != '0' {
				return n
			}
		}
		integerDigits = significant[:len(significant)-zerosNeeded]
	}
	if negative {
		return json.Number("-" + integerDigits)
	}
	return json.Number(integerDigits)
}

func decimalDigits(text string) bool {
	for _, digit := range text {
		if digit < '0' || digit > '9' {
			return false
		}
	}
	return true
}
