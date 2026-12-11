// Package jsonnum rewrites JSON numbers without changing their numeric value.
// It exists for interface-valued user JSON: decoding with UseNumber preserves
// precision, but JSON Schema integer consumers also accept decimal or exponent
// spellings such as 12.0 and 1e2 that encoding/json cannot put directly into
// an integer struct field. The package also provides a canonical semantic
// spelling for durable duplicate comparison. It never converts numbers through
// float64, so large exact integers keep every digit.
package jsonnum

import (
	"encoding/json"
	"math"
	"strconv"
	"strings"
)

// NormalizeIntegers returns v with every json.Number whose mathematical value
// is a machine-useful integer rewritten in ordinary integer spelling. Maps and
// slices are copied so normalization cannot race with or mutate caller-owned
// queued answers; all other values are left unchanged. The transformation is
// semantic, not merely lexical: 12.0 and 1e2 both mean the integer twelve in
// JSON, while non-integral values and exponent spellings too large for machine
// integer fields are preserved verbatim.
//
// This is an execution-facing adaptation, not the equality relation used for
// durable resume retries. CanonicalNumbers is the unbounded semantic form.
func NormalizeIntegers(v any) any {
	return mapNumbers(v, normalizeNumber)
}

// CanonicalNumbers returns v with every valid json.Number rewritten in one
// normalized scientific decimal spelling. Equivalent spellings of the same
// exact decimal value compare equal regardless of trailing fractional zeros,
// integer zeros, or exponent notation: 12, 12.0 and 1.2e1 all canonicalize to
// 1.2e1, and a 33-digit integer is the same value as 1e32. The representation
// is linear in the significant input digits and never expands an exponent into
// a long run of zeroes, so duplicate comparison does not become a CPU or
// memory amplification step.
//
// Signed zero is deliberately not folded: JSON decoding into float64 preserves
// the difference between 0 and -0, and an approval edit may target a float
// field. Positive zero canonicalizes to 0 and negative zero to -0.
func CanonicalNumbers(v any) any {
	return mapNumbers(v, canonicalNumber)
}

func mapNumbers(v any, rewrite func(json.Number) json.Number) any {
	switch x := v.(type) {
	case json.Number:
		return rewrite(x)
	case map[string]any:
		out := make(map[string]any, len(x))
		for key, value := range x {
			out[key] = mapNumbers(value, rewrite)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, value := range x {
			out[i] = mapNumbers(value, rewrite)
		}
		return out
	default:
		return v
	}
}

// decimalParts is the exact decimal factorization of a JSON number:
// significant * 10^scale, with leading and trailing zeroes removed. Keeping
// the trailing zeroes folded into scale is what lets canonical comparison
// treat expanded integers and exponent notation as the same value without
// materializing the zero run.
type decimalParts struct {
	negative    bool
	zero        bool
	significant string
	scale       int64
}

func parseDecimalNumber(n json.Number) (decimalParts, bool) {
	text := n.String()
	negative := strings.HasPrefix(text, "-")
	unsigned := strings.TrimPrefix(text, "-")
	mantissa := unsigned
	exponent := int64(0)
	if i := strings.IndexAny(unsigned, "eE"); i >= 0 {
		mantissa = unsigned[:i]
		parsed, err := strconv.ParseInt(unsigned[i+1:], 10, 64)
		if err != nil {
			return decimalParts{}, false
		}
		exponent = parsed
	}
	intPart, fracPart, hasFrac := strings.Cut(mantissa, ".")
	if intPart == "" || !decimalDigits(intPart) || hasFrac && (fracPart == "" || !decimalDigits(fracPart)) {
		return decimalParts{}, false
	}

	// Concatenating the mantissa digits is linear in the request payload. Do
	// not use big.Rat here: reducing an exact rational costs superlinear work
	// in the number of fractional digits and can keep a worker busy before
	// admission quota checks run.
	digits := intPart
	if hasFrac {
		digits += fracPart
	}
	significant := strings.TrimLeft(digits, "0")
	if significant == "" {
		return decimalParts{negative: negative, zero: true}, true
	}

	fracLen := int64(len(fracPart))
	if exponent < math.MinInt64+fracLen {
		return decimalParts{}, false
	}
	scale := exponent - fracLen
	trimmed := strings.TrimRight(significant, "0")
	foldedZeros := int64(len(significant) - len(trimmed))
	if scale > math.MaxInt64-foldedZeros {
		return decimalParts{}, false
	}
	return decimalParts{
		negative:    negative,
		significant: trimmed,
		scale:       scale + foldedZeros,
	}, true
}

func normalizeNumber(n json.Number) json.Number {
	parts, ok := parseDecimalNumber(n)
	if !ok {
		return n
	}
	if parts.zero {
		// JSON decoding preserves IEEE-754 negative zero in float fields. Keep
		// the sign as "-0" (which both integer and float decoders accept)
		// instead of flattening the operator's approved -0.0 edit to positive 0.
		if parts.negative {
			return json.Number("-0")
		}
		return json.Number("0")
	}
	if parts.scale < 0 {
		// parseDecimalNumber folds trailing zeroes into the scale. A negative
		// remaining scale therefore means a non-zero digit must stay after the
		// decimal point, so the value is not an integer.
		return n
	}

	// Integer-valued tool fields are machine-sized. Capping the expanded
	// spelling prevents a tiny exponent token from causing a large allocation
	// while preserving every integer that can fit ordinary signed or unsigned
	// machine integer fields. Larger exact values remain in their original
	// spelling; CanonicalNumbers handles their semantic equality separately.
	if parts.scale > 32 || int64(len(parts.significant))+parts.scale > 32 {
		return n
	}
	integerDigits := parts.significant + strings.Repeat("0", int(parts.scale))
	if parts.negative {
		return json.Number("-" + integerDigits)
	}
	return json.Number(integerDigits)
}

func canonicalNumber(n json.Number) json.Number {
	parts, ok := parseDecimalNumber(n)
	if !ok {
		return n
	}
	if parts.zero {
		if parts.negative {
			return json.Number("-0")
		}
		return json.Number("0")
	}

	// Normalize as one significand digit before the decimal point. For
	// example 12 and 1.2e1 both have significant digits "12" at scale zero,
	// giving exponent one; 0.00123 has digits "123" at scale -5, giving
	// exponent -3. This is a valid JSON number spelling, so canonical output
	// cannot collide with a user-supplied JSON string.
	significantLen := int64(len(parts.significant))
	if parts.scale > math.MaxInt64-(significantLen-1) {
		return n
	}
	pointExponent := parts.scale + significantLen - 1
	mantissa := parts.significant
	if len(parts.significant) > 1 {
		mantissa = parts.significant[:1] + "." + parts.significant[1:]
	}
	out := mantissa + "e" + strconv.FormatInt(pointExponent, 10)
	if parts.negative {
		out = "-" + out
	}
	return json.Number(out)
}

func decimalDigits(text string) bool {
	for _, digit := range text {
		if digit < '0' || digit > '9' {
			return false
		}
	}
	return true
}
