package config

import (
	"errors"
	"strings"
	"testing"
)

func TestHiddenParsePort(t *testing.T) {
	ok := map[string]int{"1": 1, "80": 80, " 8080 ": 8080, "65535": 65535, "\t443\n": 443}
	for in, want := range ok {
		got, err := ParsePort(in)
		if err != nil || got != want {
			t.Fatalf("ParsePort(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, in := range []string{"", "0", "65536", "-1", "80a", "8 0", "0x50", "+80", "1e3", "99999999999999999999"} {
		_, err := ParsePort(in)
		if !errors.Is(err, ErrInvalidPort) {
			t.Fatalf("ParsePort(%q) err = %v, want ErrInvalidPort", in, err)
		}
		if !strings.HasPrefix(err.Error(), "config: ") {
			t.Fatalf("ParsePort(%q) error %q lacks the \"config: \" prefix", in, err)
		}
	}
	if !strings.HasPrefix(ErrInvalidPort.Error(), "config: ") {
		t.Fatalf("sentinel message %q lacks prefix", ErrInvalidPort)
	}
}
