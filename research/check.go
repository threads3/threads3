package research

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

// indexMarker separates the author's report body from the generated
// Sources / Evidence index.
const indexMarker = "<!-- research-index: generated, do not edit -->"

var refRe = regexp.MustCompile(`\[([SEC]\d+)\]`)

// conflictWords mark a paragraph as explaining a disagreement.
var conflictWords = []string{"conflict", "disagree", "contest", "contradict",
	"inconsistent", "differ", "dispute", "矛盾", "不一致", "冲突", "分歧"}

// ReportBody returns report.md without the generated index.
func ReportBody(dir string) (string, error) {
	b, err := os.ReadFile(filepath.Join(dir, "report.md"))
	if err != nil {
		return "", err
	}
	body, _, _ := strings.Cut(string(b), indexMarker)
	return body, nil
}

// Check validates the notebook and report (design §4) and returns the
// list of problems; empty means PASS.
func Check(dir string) ([]string, error) {
	nb, err := Load(dir)
	if err != nil {
		return nil, err
	}
	var probs []string
	body, err := ReportBody(dir)
	if err != nil || strings.TrimSpace(body) == "" {
		probs = append(probs, "report.md missing or empty (write it with research_write_report)")
	}
	known := map[string]bool{}
	for _, s := range nb.Sources {
		known[s.ID] = true
	}
	for _, e := range nb.Evidence {
		known[e.ID] = true
	}
	for _, c := range nb.Claims {
		known[c.ID] = true
	}
	cited := map[string]bool{}
	for _, m := range refRe.FindAllStringSubmatch(body, -1) {
		cited[m[1]] = true
		if !known[m[1]] {
			probs = append(probs, fmt.Sprintf("report cites [%s], which does not exist in the notebook", m[1]))
		}
	}
	paragraphs := strings.Split(body, "\n\n")
	for _, c := range nb.Claims {
		refs := append([]string{c.ID}, c.EvidenceIDs...)
		isCited := false
		for _, r := range refs {
			if cited[r] {
				isCited = true
			}
		}
		if c.Status == StatusUnverified {
			isCited = cited[c.ID]
		}
		if !isCited {
			if c.Status == StatusUnverified {
				probs = append(probs, fmt.Sprintf("unverified claim %s is not flagged in the report (cite it as [%s])", c.ID, c.ID))
			} else {
				probs = append(probs, fmt.Sprintf("%s claim %s is not cited in the report (cite [%s] or its evidence)", c.Status, c.ID, c.ID))
			}
			continue
		}
		if c.Status == StatusContested && !contestExplained(paragraphs, refs) {
			probs = append(probs, fmt.Sprintf("contested claim %s: the paragraph citing it must explain the conflict", c.ID))
		}
	}
	for _, s := range nb.Sources {
		text, err := SourceText(dir, s.ID)
		if err != nil {
			probs = append(probs, fmt.Sprintf("source %s file missing", s.ID))
			continue
		}
		if digest(text) != s.SHA256 {
			probs = append(probs, fmt.Sprintf("source %s content changed since retrieval", s.ID))
		}
	}
	for _, e := range nb.Evidence {
		text, err := SourceText(dir, e.SourceID)
		if err == nil && locateQuote(string(text), e.Quote) == 0 {
			probs = append(probs, fmt.Sprintf("evidence %s no longer matches %s", e.ID, e.SourceID))
		}
	}
	return probs, nil
}

func contestExplained(paragraphs, refs []string) bool {
	for _, p := range paragraphs {
		hit := false
		for _, r := range refs {
			if strings.Contains(p, "["+r+"]") {
				hit = true
			}
		}
		if !hit {
			continue
		}
		low := strings.ToLower(p)
		for _, w := range conflictWords {
			if strings.Contains(low, w) {
				return true
			}
		}
	}
	return false
}

// renderIndex builds the generated Sources / Evidence / Claims index.
func renderIndex(nb *Notebook) string {
	var b strings.Builder
	b.WriteString("\n\n" + indexMarker + "\n\n## Sources\n\n")
	for _, s := range nb.Sources {
		fmt.Fprintf(&b, "- [%s] %s — %s (retrieved %s, sha256 %s)\n", s.ID, s.Title, s.Locator,
			s.RetrievedAt.Format("2006-01-02"), s.SHA256[:12])
	}
	b.WriteString("\n## Evidence\n\n")
	for _, e := range nb.Evidence {
		fmt.Fprintf(&b, "- [%s] %s line %d: “%s”\n", e.ID, e.SourceID, e.Line, e.Quote)
	}
	b.WriteString("\n## Claims\n\n")
	for _, c := range nb.Claims {
		fmt.Fprintf(&b, "- [%s] (%s) %s", c.ID, c.Status, c.Text)
		if len(c.EvidenceIDs) > 0 {
			fmt.Fprintf(&b, " — %s", strings.Join(c.EvidenceIDs, ", "))
		}
		b.WriteString("\n")
	}
	return b.String()
}

// WriteReport saves body (any previous generated index stripped) plus a
// fresh index.
func WriteReport(dir, markdown string, nb *Notebook) error {
	body, _, _ := strings.Cut(markdown, indexMarker)
	return writeAtomic(filepath.Join(dir, "report.md"),
		[]byte(strings.TrimRight(body, "\n")+renderIndex(nb)))
}
