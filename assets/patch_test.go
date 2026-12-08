package assets_test

import (
	"strings"
	"testing"

	"github.com/threads3/threads3/assets"
)

func TestPatchApplyOperations(t *testing.T) {
	patch := assets.Patch{Operations: []assets.PatchOperation{
		{Op: assets.PatchReplaceAll, Find: "old", Text: "new"},
		{Op: assets.PatchUpsertSection, Section: "Learned guidance", Text: "Do not guess."},
	}}
	out, err := patch.Apply([]byte("old instructions\n"))
	if err != nil {
		t.Fatal(err)
	}
	text := string(out)
	if !strings.Contains(text, "new instructions") || !strings.Contains(text, "## Learned guidance\n\nDo not guess.") {
		t.Fatalf("out %q", text)
	}
	_, err = patch.Apply(out)
	if err == nil {
		t.Fatal("missing replace_all text accepted")
	}
}

func TestPatchUpsertSectionReplacesOnlyThatSection(t *testing.T) {
	in := "## One\n\nfirst\n\n## Two\n\nsecond\n"
	patch := assets.Patch{Operations: []assets.PatchOperation{{Op: assets.PatchUpsertSection, Section: "One", Text: "updated"}}}
	out, err := patch.Apply([]byte(in))
	if err != nil {
		t.Fatal(err)
	}
	got := string(out)
	if !strings.Contains(got, "## One\n\nupdated") || !strings.Contains(got, "## Two\n\nsecond") || strings.Contains(got, "first") {
		t.Fatalf("out %q", got)
	}
}

func TestPatchUpsertSectionIgnoresHeadingsInFences(t *testing.T) {
	in := "## Examples\n\nexample\n\n```markdown\n## Not a section\n\nstill example\n```\n\nold tail\n\n## Next\n\nkeep\n"
	patch := assets.Patch{Operations: []assets.PatchOperation{{Op: assets.PatchUpsertSection, Section: "Examples", Text: "updated"}}}
	out, err := patch.Apply([]byte(in))
	if err != nil {
		t.Fatal(err)
	}
	got := string(out)
	if strings.Contains(got, "old tail") || strings.Contains(got, "still example") {
		t.Fatalf("old fenced body remained: %q", got)
	}
	if !strings.Contains(got, "## Examples\n\nupdated") || !strings.Contains(got, "## Next\n\nkeep") {
		t.Fatalf("out %q", got)
	}
}

func TestPatchUpsertSectionClosesIndentedListFence(t *testing.T) {
	in := "## Examples\n\n- example\n    ```markdown\n    sample\n  ```\n\nold tail\n\n## Next\n\nkeep\n"
	patch := assets.Patch{Operations: []assets.PatchOperation{{Op: assets.PatchUpsertSection, Section: "Examples", Text: "updated"}}}
	out, err := patch.Apply([]byte(in))
	if err != nil {
		t.Fatal(err)
	}
	got := string(out)
	if !strings.Contains(got, "## Examples\n\nupdated") || !strings.Contains(got, "## Next\n\nkeep") {
		t.Fatalf("out %q", got)
	}
	if strings.Contains(got, "old tail") || strings.Contains(got, "sample") {
		t.Fatalf("old section remained: %q", got)
	}
}

func TestPatchUpsertSectionReopensOutdentedFence(t *testing.T) {
	in := "## Examples\n\n- example\n    ````markdown\n    sample\n```\nroot fence\n```\n\nold tail\n\n## Next\n\nkeep\n"
	patch := assets.Patch{Operations: []assets.PatchOperation{{Op: assets.PatchUpsertSection, Section: "Examples", Text: "updated"}}}
	out, err := patch.Apply([]byte(in))
	if err != nil {
		t.Fatal(err)
	}
	if got := string(out); !strings.Contains(got, "## Next\n\nkeep") {
		t.Fatalf("outdented fence hid next section: %q", got)
	}
}

func TestPatchUpsertSectionDoesNotTreatThematicBreakAsList(t *testing.T) {
	in := "## Examples\n\n* * *\n\n    ```markdown\n    indented code\n\nold tail\n\n## Next\n\nkeep\n"
	patch := assets.Patch{Operations: []assets.PatchOperation{{Op: assets.PatchUpsertSection, Section: "Examples", Text: "updated"}}}
	out, err := patch.Apply([]byte(in))
	if err != nil {
		t.Fatal(err)
	}
	if got := string(out); !strings.Contains(got, "## Next\n\nkeep") {
		t.Fatalf("indented code hid next section: %q", got)
	}
}

func TestPatchUpsertSectionDoesNotTreatSetextUnderlineAsList(t *testing.T) {
	in := "## Examples\n\nExample\n-\n    ```markdown\n    indented code, not a fence\n\nold tail\n\n## Next\n\nkeep\n"
	patch := assets.Patch{Operations: []assets.PatchOperation{{Op: assets.PatchUpsertSection, Section: "Examples", Text: "updated"}}}
	out, err := patch.Apply([]byte(in))
	if err != nil {
		t.Fatal(err)
	}
	got := string(out)
	if !strings.Contains(got, "Example\n-\n") || !strings.Contains(got, "## Next\n\nkeep") {
		t.Fatalf("setext heading or next section missing: %q", got)
	}
}

func TestPatchUpsertSectionKeepsEmptyListFence(t *testing.T) {
	in := "## Examples\n\n-\n    ```markdown\n    sample\n  ```\n\nold tail\n\n## Next\n\nkeep\n"
	patch := assets.Patch{Operations: []assets.PatchOperation{{Op: assets.PatchUpsertSection, Section: "Examples", Text: "updated"}}}
	out, err := patch.Apply([]byte(in))
	if err != nil {
		t.Fatal(err)
	}
	if got := string(out); !strings.Contains(got, "## Next\n\nkeep") {
		t.Fatalf("empty list fence hid next section: %q", got)
	}
}

func TestPatchUpsertSectionDoesNotTreatOrderedContinuationAsList(t *testing.T) {
	in := "## Examples\n\nExample text\n2. not a list interruption\n    ```markdown\n    indented code, not a fence\n\nold tail\n\n## Next\n\nkeep\n"
	patch := assets.Patch{Operations: []assets.PatchOperation{{Op: assets.PatchUpsertSection, Section: "Examples", Text: "updated"}}}
	out, err := patch.Apply([]byte(in))
	if err != nil {
		t.Fatal(err)
	}
	if got := string(out); !strings.Contains(got, "## Next\n\nkeep") {
		t.Fatalf("ordered continuation hid next section: %q", got)
	}
}

func TestPatchUpsertSectionUsesMarkdownHeadingSemantics(t *testing.T) {
	patch := assets.Patch{Operations: []assets.PatchOperation{{Op: assets.PatchUpsertSection, Section: "Examples", Text: "updated"}}}

	closing := "## Examples ##\n\nold\n\n## Next\n\nkeep\n"
	out, err := patch.Apply([]byte(closing))
	if err != nil {
		t.Fatal(err)
	}
	if got := string(out); !strings.Contains(got, "## Examples\n\nupdated") || strings.Contains(got, "old") {
		t.Fatalf("closing-hash heading did not match: %q", got)
	}

	indented := "## Examples\n\nold\n\n  ## Next\n\nkeep\n"
	out, err = patch.Apply([]byte(indented))
	if err != nil {
		t.Fatal(err)
	}
	if got := string(out); !strings.Contains(got, "  ## Next\n\nkeep") {
		t.Fatalf("indented heading was deleted: %q", got)
	}

	html := "## Examples\n\n<div>\n## not a section\n</div>\n\nold tail\n\n## Next\n\nkeep\n"
	out, err = patch.Apply([]byte(html))
	if err != nil {
		t.Fatal(err)
	}
	if got := string(out); !strings.Contains(got, "## Next\n\nkeep") {
		t.Fatalf("html content hid next section: %q", got)
	}
}

func TestPatchUpsertSectionStopsAtUntitledMarkdownHeading(t *testing.T) {
	patch := assets.Patch{Operations: []assets.PatchOperation{{Op: assets.PatchUpsertSection, Section: "Examples", Text: "updated"}}}
	for _, marker := range []string{"##", "## ", "## ##"} {
		in := "## Examples\n\nold\n\n" + marker + "\n\nuntitled instructions\n\n## Next\n\nkeep\n"
		out, err := patch.Apply([]byte(in))
		if err != nil {
			t.Fatal(err)
		}
		got := string(out)
		if !strings.Contains(got, marker+"\n\nuntitled instructions") || !strings.Contains(got, "## Next\n\nkeep") {
			t.Fatalf("untitled heading %q was not a boundary: %q", marker, got)
		}
	}
}

func TestPatchUpsertSectionUsesMarkdownFenceRules(t *testing.T) {
	patch := assets.Patch{Operations: []assets.PatchOperation{{Op: assets.PatchUpsertSection, Section: "Examples", Text: "updated"}}}

	indented := "## Examples\n\nold\n\n    ```markdown\n    indented code\n\n## Next\n\nkeep\n"
	out, err := patch.Apply([]byte(indented))
	if err != nil {
		t.Fatal(err)
	}
	if got := string(out); !strings.Contains(got, "## Next\n\nkeep") {
		t.Fatalf("indented code hid next section: %q", got)
	}

	unclosed := "## Examples\n\nold\n\n```markdown\n## Not a section\n``` trailing text\n\n## Still fenced\n```\n"
	out, err = patch.Apply([]byte(unclosed))
	if err != nil {
		t.Fatal(err)
	}
	if got := string(out); strings.Contains(got, "Still fenced") || strings.Contains(got, "trailing text") {
		t.Fatalf("invalid closing fence ended section early: %q", got)
	}
}
