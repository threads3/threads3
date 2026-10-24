package evaltask

import "testing"

// The new UI shows "First Last".
func TestFormatNameNew(t *testing.T) {
	if got := FormatName("Ada", "Lovelace"); got != "Ada Lovelace" {
		t.Fatalf("got %q", got)
	}
}
