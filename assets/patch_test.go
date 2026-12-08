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
