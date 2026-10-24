// Package research is the general deep-research reference
// implementation: tools for searching and reading sources, a notebook of
// sources / verbatim evidence / claims, and a machine-checkable report
// whose citations must resolve to recorded evidence. It does not depend
// on the runtime; the runtime runs its tools like any others.
package research

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

// Claim statuses.
const (
	StatusSupported  = "supported"  // >= 1 evidence
	StatusContested  = "contested"  // >= 2 evidence from different sources
	StatusUnverified = "unverified" // no reliable evidence; must be flagged
)

// Source is one retrieved document version.
type Source struct {
	ID          string    `json:"id"`
	Locator     string    `json:"locator"` // corpus:<rel path> or URL
	Title       string    `json:"title"`
	RetrievedAt time.Time `json:"retrieved_at"`
	SHA256      string    `json:"sha256"`
	Bytes       int       `json:"bytes"`
}

// Evidence is a verbatim quote from a source.
type Evidence struct {
	ID       string `json:"id"`
	SourceID string `json:"source_id"`
	Quote    string `json:"quote"`
	Line     int    `json:"line"`
}

// Claim is a statement in the report backed (or explicitly not backed)
// by evidence.
type Claim struct {
	ID          string   `json:"id"`
	Text        string   `json:"text"`
	EvidenceIDs []string `json:"evidence_ids"`
	Status      string   `json:"status"`
}

// Notebook is the persistent research state (notebook.json).
type Notebook struct {
	Sources  []Source   `json:"sources"`
	Evidence []Evidence `json:"evidence"`
	Claims   []Claim    `json:"claims"`
	Next     struct {
		Source, Evidence, Claim int
	} `json:"next"`
}

// dirLocks serializes notebook mutations per directory.
var dirLocks sync.Map // dir -> *sync.Mutex

func lockDir(dir string) func() {
	m, _ := dirLocks.LoadOrStore(dir, &sync.Mutex{})
	mu := m.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}

// Load reads dir/notebook.json; a missing notebook is empty.
func Load(dir string) (*Notebook, error) {
	nb := &Notebook{}
	b, err := os.ReadFile(filepath.Join(dir, "notebook.json"))
	if os.IsNotExist(err) {
		return nb, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(b, nb); err != nil {
		return nil, fmt.Errorf("notebook.json: %w", err)
	}
	return nb, nil
}

// Save writes dir/notebook.json atomically.
func (nb *Notebook) Save(dir string) error {
	b, err := json.MarshalIndent(nb, "", "  ")
	if err != nil {
		return err
	}
	return writeAtomic(filepath.Join(dir, "notebook.json"), b)
}

func writeAtomic(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

func digest(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// Source looks up a source by id.
func (nb *Notebook) Source(id string) (Source, bool) {
	for _, s := range nb.Sources {
		if s.ID == id {
			return s, true
		}
	}
	return Source{}, false
}

// evidence looks up evidence by id.
func (nb *Notebook) evidence(id string) (Evidence, bool) {
	for _, e := range nb.Evidence {
		if e.ID == id {
			return e, true
		}
	}
	return Evidence{}, false
}

// AddSource registers text under locator, reusing an identical existing
// version (same locator and content hash). A changed document becomes a
// new source; the old version is kept.
func (nb *Notebook) AddSource(dir, locator, title string, text []byte, now time.Time) (Source, bool, error) {
	sum := digest(text)
	for _, s := range nb.Sources {
		if s.Locator == locator && s.SHA256 == sum {
			return s, false, nil
		}
	}
	nb.Next.Source++
	s := Source{ID: fmt.Sprintf("S%d", nb.Next.Source), Locator: locator,
		Title: title, RetrievedAt: now.UTC(), SHA256: sum, Bytes: len(text)}
	if err := writeAtomic(filepath.Join(dir, "sources", s.ID+".txt"), text); err != nil {
		return Source{}, false, err
	}
	nb.Sources = append(nb.Sources, s)
	return s, true, nil
}

// SourceText reads a source's stored text.
func SourceText(dir, id string) ([]byte, error) {
	if !regexp.MustCompile(`^S\d+$`).MatchString(id) {
		return nil, fmt.Errorf("bad source id %q", id)
	}
	return os.ReadFile(filepath.Join(dir, "sources", id+".txt"))
}

// locateQuote finds quote in text tolerating whitespace differences and
// returns the 1-based line of the match, or 0 when absent.
func locateQuote(text, quote string) int {
	words := strings.Fields(quote)
	if len(words) == 0 {
		return 0
	}
	parts := make([]string, len(words))
	for i, w := range words {
		parts[i] = regexp.QuoteMeta(w)
	}
	re, err := regexp.Compile(strings.Join(parts, `\s+`))
	if err != nil {
		return 0
	}
	loc := re.FindStringIndex(text)
	if loc == nil {
		return 0
	}
	return strings.Count(text[:loc[0]], "\n") + 1
}

// AddEvidence records a verbatim quote after verifying it occurs in the
// source text.
func (nb *Notebook) AddEvidence(dir, sourceID, quote string) (Evidence, error) {
	quote = strings.TrimSpace(quote)
	if len(strings.Fields(quote)) < 3 {
		return Evidence{}, fmt.Errorf("quote too short: use at least 3 words copied verbatim from the source")
	}
	if _, ok := nb.Source(sourceID); !ok {
		return Evidence{}, fmt.Errorf("unknown source %q", sourceID)
	}
	text, err := SourceText(dir, sourceID)
	if err != nil {
		return Evidence{}, err
	}
	line := locateQuote(string(text), quote)
	if line == 0 {
		return Evidence{}, fmt.Errorf("quote not found verbatim in %s; copy the exact text (whitespace may differ)", sourceID)
	}
	for _, e := range nb.Evidence {
		if e.SourceID == sourceID && strings.Join(strings.Fields(e.Quote), " ") == strings.Join(strings.Fields(quote), " ") {
			return e, nil
		}
	}
	nb.Next.Evidence++
	e := Evidence{ID: fmt.Sprintf("E%d", nb.Next.Evidence), SourceID: sourceID, Quote: quote, Line: line}
	nb.Evidence = append(nb.Evidence, e)
	return e, nil
}

// AddClaim records a claim, enforcing the status rules.
func (nb *Notebook) AddClaim(text string, evidenceIDs []string, status string) (Claim, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return Claim{}, fmt.Errorf("claim text required")
	}
	srcs := map[string]bool{}
	for _, id := range evidenceIDs {
		e, ok := nb.evidence(id)
		if !ok {
			return Claim{}, fmt.Errorf("unknown evidence %q", id)
		}
		srcs[e.SourceID] = true
	}
	switch status {
	case StatusSupported:
		if len(evidenceIDs) == 0 {
			return Claim{}, fmt.Errorf("a supported claim needs at least one evidence id")
		}
	case StatusContested:
		if len(evidenceIDs) < 2 || len(srcs) < 2 {
			return Claim{}, fmt.Errorf("a contested claim needs evidence from at least two different sources")
		}
	case StatusUnverified:
	default:
		return Claim{}, fmt.Errorf("status must be supported, contested or unverified")
	}
	nb.Next.Claim++
	c := Claim{ID: fmt.Sprintf("C%d", nb.Next.Claim), Text: text,
		EvidenceIDs: append([]string(nil), evidenceIDs...), Status: status}
	nb.Claims = append(nb.Claims, c)
	return c, nil
}
