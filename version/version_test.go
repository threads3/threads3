package version

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

// TestVersionIsReleasable pins the release contract: Version is a bare
// semantic version (tags are "v"+Version, `threads3 new` requires that
// tag) and CHANGELOG.md has a section for it.
func TestVersionIsReleasable(t *testing.T) {
	if !regexp.MustCompile(`^\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$`).MatchString(Version) {
		t.Fatalf("Version %q is not a bare semantic version (no leading v)", Version)
	}
	b, err := os.ReadFile("../CHANGELOG.md")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), "\n## ["+Version+"]") {
		t.Fatalf("CHANGELOG.md has no \"## [%s]\" section", Version)
	}
}
