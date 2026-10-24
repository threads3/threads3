package evaltask

import "testing"

// Legacy directory listings show "Last, First".
func TestFormatNameLegacy(t *testing.T) {
	if got := FormatName("Ada", "Lovelace"); got != "Lovelace, Ada" {
		t.Fatalf("got %q", got)
	}
}
