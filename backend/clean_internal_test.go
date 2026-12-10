package backend

import "testing"

func TestCleanWindowsPathSegmentsRemovesTrailingAliases(t *testing.T) {
	// The helper is pure so the Windows canonicalization branch remains
	// testable on the Linux development fleet. Dot-dot input is already
	// resolved by path.Clean before this helper runs; here "..." is a regular
	// filename made entirely of insignificant trailing dots.
	if got := cleanWindowsPathSegments("/tmp/dir /file. "); got != "/tmp/dir/file" {
		t.Fatalf("cleanWindowsPathSegments() = %q", got)
	}
	if got := cleanWindowsPathSegments("/tmp/..."); got != "/tmp" {
		t.Fatalf("cleanWindowsPathSegments() = %q", got)
	}
}
