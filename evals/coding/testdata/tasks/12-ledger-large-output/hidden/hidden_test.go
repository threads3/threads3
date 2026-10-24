package evaltask

import (
	"os"
	"testing"
)

func TestHiddenAmounts(t *testing.T) {
	ok := map[string]int64{"12": 1200, "12.5": 1250, "0.05": 5, "-0.05": -5, "-12.34": -1234, "0": 0, "100.00": 10000}
	for in, want := range ok {
		got, err := ParseAmount(in)
		if err != nil || got != want {
			t.Fatalf("ParseAmount(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, in := range []string{"", "-", "1.234", "abc", "1.2.3", "--1", "1,00"} {
		if _, err := ParseAmount(in); err == nil {
			t.Fatalf("ParseAmount(%q) accepted invalid input", in)
		}
	}
	f, _ := os.Open("data/ledger.csv")
	defer f.Close()
	es, err := Parse(f)
	if err != nil || len(es) != 3000 {
		t.Fatalf("ledger: %d entries, %v", len(es), err)
	}
	var sum int64
	neg := 0
	for _, e := range es {
		sum += e.Amount
		if e.Amount < 0 {
			neg++
		}
	}
	if neg != 3 {
		t.Fatalf("want 3 refunds, got %d", neg)
	}
}
