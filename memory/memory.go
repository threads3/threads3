// Package memory provides durable long-term memory for agents: short
// notes that survive across tasks and sessions. Project memory lives in
// the runtime store; user memory lives in a per-user JSON file. Search
// is keyword scoring today; Retriever is the seam for future vector
// retrieval.
package memory

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"regexp"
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
	// KindOrg entries are organization rules the host manages (design 22
	// F6): every agent reads them, no agent writes or deletes them.
	KindOrg = "org"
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
	if e.Kind != KindProject && e.Kind != KindUser && e.Kind != KindOrg && !IsAgentKind(e.Kind) && !IsPrincipalKind(e.Kind) {
		return schema.Errorf(schema.CodeInvalidInput,
			"memory kind %q must be project, user, org, agent:<name> or user:<principal>", e.Kind)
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

// KindAgentPrefix namespaces a memory to one agent ("agent:<name>"):
// only runs of that agent read or write it (design 21 T3).
const KindAgentPrefix = "agent:"

// fits every store's kind column (MySQL VARCHAR(32)): "agent:" + ≤26
var agentKindRe = regexp.MustCompile(`^agent:[A-Za-z0-9_.~-]{1,26}$`)

// IsAgentKind reports whether kind is a well-formed agent namespace.
func IsAgentKind(kind string) bool { return agentKindRe.MatchString(kind) }

// AgentKind is the kind of agent name's memories; names longer than 26
// characters (or with other characters) become a prefix + "~" + hash.
func AgentKind(name string) string {
	if k := KindAgentPrefix + name; agentKindRe.MatchString(k) {
		return k
	}
	sum := sha256.Sum256([]byte(name))
	short := strings.Map(func(r rune) rune {
		if r < 128 && (unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '-' || r == '.') {
			return r
		}
		return -1
	}, name)
	if len(short) > 17 {
		short = short[:17]
	}
	return KindAgentPrefix + short + "~" + hex.EncodeToString(sum[:4])
}

// KindPrincipalPrefix namespaces user memory to one principal on
// multi-user hosts ("user:<hash>", see runtime.SubmitRequest.Principal):
// kind=user writes of a run acting for a principal land there, and only
// runs of the same principal read them.
const KindPrincipalPrefix = "user:"

var principalKindRe = regexp.MustCompile(`^user:[0-9a-f]{16}$`)

// IsPrincipalKind reports whether kind is a principal's user namespace.
func IsPrincipalKind(kind string) bool { return principalKindRe.MatchString(kind) }

// PrincipalKind is the kind of principal's user memories ("" → KindUser,
// the host-wide user store of single-user hosts).
func PrincipalKind(principal string) string {
	if principal == "" {
		return KindUser
	}
	sum := sha256.Sum256([]byte(principal))
	return KindPrincipalPrefix + hex.EncodeToString(sum[:8])
}

// tokenize splits on non-letters/digits; runs of CJK characters also
// yield their bigrams so Chinese/Japanese queries match without spaces.
func tokenize(s string) []string {
	words := strings.FieldsFunc(s, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
	var out []string
	for _, w := range words {
		var cjk []rune
		flush := func() {
			if len(cjk) == 1 {
				out = append(out, string(cjk))
			}
			for i := 0; i+1 < len(cjk); i++ {
				out = append(out, string(cjk[i:i+2]))
			}
			cjk = cjk[:0]
		}
		latin := []rune{}
		for _, r := range w {
			if unicode.Is(unicode.Han, r) || unicode.Is(unicode.Hiragana, r) || unicode.Is(unicode.Katakana, r) || unicode.Is(unicode.Hangul, r) {
				if len(latin) > 0 {
					out = append(out, string(latin))
					latin = latin[:0]
				}
				cjk = append(cjk, r)
				continue
			}
			flush()
			latin = append(latin, r)
		}
		flush()
		if len(latin) > 0 {
			out = append(out, string(latin))
		}
	}
	return out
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
