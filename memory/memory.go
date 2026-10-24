// Package memory provides durable long-term memory for agents: short
// notes that survive across tasks and sessions. Project memory lives in
// the runtime store; user memory lives in a per-user JSON file. Search
// is keyword scoring today; Retriever is the seam for future vector
// retrieval.
package memory

import (
	"context"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// Entry kinds.
const (
	KindProject = "project"
	KindUser    = "user"
)

// MaxContent bounds a single entry (2 KiB).
const MaxContent = 2048

// Entry is one memory note.
type Entry struct {
	ID      string `json:"id"`
	Kind    string `json:"kind"`
	Content string `json:"content"`
	// Source is the run_id that wrote the entry ("" when unknown).
	Source    string    `json:"source"`
	CreatedAt time.Time `json:"created_at"`
}

// Store persists and searches memory entries.
type Store interface {
	// Add validates and stores e; returns the stored entry.
	Add(ctx context.Context, e Entry) (Entry, error)
	// List returns entries of a kind ("" = all), newest first.
	List(ctx context.Context, kind string) ([]Entry, error)
	// Delete removes an entry; unknown ids yield not_found.
	Delete(ctx context.Context, id string) error
	// Search returns the best keyword matches, newest first on ties.
	Search(ctx context.Context, query string, limit int) ([]Entry, error)
}

// Retriever is the seam for future semantic/vector retrieval; keyword
// search implements it today.
type Retriever interface {
	Retrieve(ctx context.Context, query string, limit int) ([]Entry, error)
}

// secretPatterns are cheap signatures that must never be persisted.
var secretPatterns = []string{"sk-", "AKIA", "-----BEGIN", "ghp_", "xoxb-"}

// Validate checks kind and content bounds and rejects obvious secrets.
func Validate(e Entry) error {
	if e.Kind != KindProject && e.Kind != KindUser {
		return schema.Errorf(schema.CodeInvalidInput,
			"memory kind %q must be project or user", e.Kind)
	}
	if strings.TrimSpace(e.Content) == "" {
		return schema.Errorf(schema.CodeInvalidInput, "memory content empty")
	}
	if utf8.RuneCountInString(e.Content) > 0 && len(e.Content) > MaxContent {
		return schema.Errorf(schema.CodeInvalidInput,
			"memory content exceeds %d bytes", MaxContent)
	}
	for _, p := range secretPatterns {
		if strings.Contains(e.Content, p) {
			return schema.Errorf(schema.CodeInvalidInput,
				"memory content looks like a secret (%s…); refusing to store", p)
		}
	}
	return nil
}

// tokenize splits on non-letters/digits and lowercases.
func tokenize(s string) []string {
	return strings.FieldsFunc(s, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
}

type scored struct {
	e     Entry
	score int
}

// Search ranks entries by the number of lowercase query tokens matched
// in the content, newest first on ties. Empty query lists newest first.
func Search(entries []Entry, query string, limit int) []Entry {
	terms := map[string]bool{}
	for _, tok := range tokenize(strings.ToLower(query)) {
		terms[tok] = true
	}
	var hits []scored
	for _, e := range entries {
		if len(terms) == 0 {
			hits = append(hits, scored{e, 0})
			continue
		}
		content := strings.ToLower(e.Content)
		score := 0
		for term := range terms {
			if strings.Contains(content, term) {
				score++
			}
		}
		if score > 0 {
			hits = append(hits, scored{e, score})
		}
	}
	sortMem(hits)
	out := make([]Entry, 0, len(hits))
	for _, h := range hits {
		if limit > 0 && len(out) >= limit {
			break
		}
		out = append(out, h.e)
	}
	return out
}

// sortMem orders by score desc, then CreatedAt desc.
func sortMem(hits []scored) {
	for i := 1; i < len(hits); i++ {
		for j := i; j > 0; j-- {
			a, b := hits[j-1], hits[j]
			if b.score > a.score ||
				(b.score == a.score && b.e.CreatedAt.After(a.e.CreatedAt)) {
				hits[j-1], hits[j] = b, a
			} else {
				break
			}
		}
	}
}

// toRecord/toEntry bridge the store layer.
func toRecord(e Entry) *store.MemoryRecord {
	return &store.MemoryRecord{
		ID: e.ID, Kind: e.Kind, Content: e.Content,
		Source: e.Source, CreatedAt: e.CreatedAt,
	}
}

func fromRecord(r store.MemoryRecord) Entry {
	return Entry{
		ID: r.ID, Kind: r.Kind, Content: r.Content,
		Source: r.Source, CreatedAt: r.CreatedAt,
	}
}
