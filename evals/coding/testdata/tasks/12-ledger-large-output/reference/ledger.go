package evaltask

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// Entry is one ledger line. Amount is in cents; refunds are negative.
type Entry struct {
	ID     int
	Name   string
	Amount int64
}

// ParseAmount parses a decimal amount with an optional leading minus
// sign and at most two fractional digits ("12", "12.5", "-0.05").
func ParseAmount(s string) (int64, error) {
	neg := strings.HasPrefix(s, "-")
	body := strings.TrimPrefix(s, "-")
	whole, frac, _ := strings.Cut(body, ".")
	if len(frac) > 2 {
		return 0, fmt.Errorf("amount %q: too many decimals", s)
	}
	for len(frac) < 2 {
		frac += "0"
	}
	w, err := strconv.ParseUint(whole, 10, 63)
	if err != nil {
		return 0, fmt.Errorf("amount %q: %v", s, err)
	}
	f, err := strconv.ParseUint(frac, 10, 63)
	if err != nil {
		return 0, fmt.Errorf("amount %q: %v", s, err)
	}
	v := int64(w*100 + f)
	if neg {
		v = -v
	}
	return v, nil
}

// Parse reads a CSV ledger with an "id,name,amount" header.
func Parse(r io.Reader) ([]Entry, error) {
	sc := bufio.NewScanner(r)
	var out []Entry
	line := 0
	for sc.Scan() {
		line++
		if line == 1 {
			continue
		}
		parts := strings.Split(sc.Text(), ",")
		if len(parts) != 3 {
			return nil, fmt.Errorf("line %d: want 3 fields", line)
		}
		id, err := strconv.Atoi(parts[0])
		if err != nil {
			return nil, fmt.Errorf("line %d: bad id: %v", line, err)
		}
		amt, err := ParseAmount(parts[2])
		if err != nil {
			return nil, fmt.Errorf("line %d: %v", line, err)
		}
		out = append(out, Entry{ID: id, Name: parts[1], Amount: amt})
	}
	return out, sc.Err()
}
