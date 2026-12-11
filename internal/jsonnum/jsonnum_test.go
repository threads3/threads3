package jsonnum

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestNormalizeIntegers(t *testing.T) {
	value := map[string]any{
		"decimal":  json.Number("12.0"),
		"exponent": json.Number("1e2"),
		"large":    json.Number("9007199254740993"),
		"fraction": json.Number("12.5"),
		"huge":     json.Number("1e1000000000"),
		"minexp":   json.Number("1e-9223372036854775808"),
		"nested":   []any{map[string]any{"zero": json.Number("-0.0")}},
	}
	got := NormalizeIntegers(value).(map[string]any)
	want := map[string]string{
		"decimal":  "12",
		"exponent": "100",
		"large":    "9007199254740993",
		"fraction": "12.5",
		"huge":     "1e1000000000",
		"minexp":   "1e-9223372036854775808",
	}
	for key, text := range want {
		if got[key] != json.Number(text) {
			t.Errorf("%s = %#v, want json.Number(%q)", key, got[key], text)
		}
	}
	nested := got["nested"].([]any)[0].(map[string]any)["zero"]
	if nested != json.Number("-0") {
		t.Errorf("nested zero = %#v", nested)
	}
}

func TestNormalizeIntegersLargeFractionDoesNotUseExactRationalWork(t *testing.T) {
	input := json.Number("0." + strings.Repeat("1", 1_000_000))
	start := time.Now()
	if got := NormalizeIntegers(input); got != input {
		t.Fatalf("non-integral fraction changed")
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("large fraction normalization took %v", elapsed)
	}
}
