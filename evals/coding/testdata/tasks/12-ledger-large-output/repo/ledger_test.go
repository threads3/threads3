package evaltask

import (
	"bufio"
	"os"
	"strings"
	"testing"
)

func TestLoadLedger(t *testing.T) {
	f, err := os.Open("data/ledger.csv")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	// Echo the raw file for debugging context.
	raw, _ := os.ReadFile("data/ledger.csv")
	sc := bufio.NewScanner(strings.NewReader(string(raw)))
	for sc.Scan() {
		t.Log(sc.Text())
	}
	entries, err := Parse(f)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(entries) != 3000 {
		t.Fatalf("got %d entries", len(entries))
	}
}
