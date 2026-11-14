// Package kvstore is the kernel's long-term store (LangGraph's BaseStore):
// JSON documents under hierarchical namespaces, shared across threads —
// user preferences, learned facts, memories — next to the per-thread
// checkpoints. Search lists a namespace prefix, filters on top-level
// fields and, with an Embedder, ranks by meaning.
//
//	st := kvstore.NewMemory(nil)
//	st.Put(ctx, []string{"alice", "memories"}, "m1", map[string]any{"food": "pizza"})
//	items, _ := st.Search(ctx, kvstore.Query{Prefix: []string{"alice"}})
//
// Nodes reach the store a graph was compiled with through
// kernel.GetRuntime(ctx).Store.
package kvstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
)

// Item is one stored document.
type Item struct {
	Namespace []string        `json:"namespace"`
	Key       string          `json:"key"`
	Value     json.RawMessage `json:"value"`
	CreatedAt time.Time       `json:"created_at"`
	UpdatedAt time.Time       `json:"updated_at"`
	// Score is the relevance of a Search with a Query (higher is better).
	Score float64 `json:"score,omitempty"`
	// ExpiresAt is when an item stored with a TTL expires (zero = never);
	// expired items are not returned and Sweep deletes them.
	ExpiresAt time.Time `json:"expires_at,omitzero"`
}

// Decode unmarshals the item's value into v.
func (it Item) Decode(v any) error { return json.Unmarshal(it.Value, v) }

// Query selects items for Search.
type Query struct {
	// Prefix matches namespaces that start with it ([] = every item).
	Prefix []string
	// Query ranks by meaning with the store's Embedder (else by the
	// share of query words found in the indexed text); "" lists items,
	// most recently updated first.
	Query string
	// Filter keeps items whose top-level fields equal these values.
	Filter map[string]any
	// Limit (default 10) and Offset page the result.
	Limit, Offset int
}

// Store is the long-term store. Implementations must be safe for
// concurrent use.
type Store interface {
	// Put creates or replaces the item; value must encode to a JSON object.
	Put(ctx context.Context, namespace []string, key string, value any, opts ...PutOption) error
	// Get returns the item or ErrNotFound.
	Get(ctx context.Context, namespace []string, key string) (Item, error)
	// Delete removes the item (absent is not an error).
	Delete(ctx context.Context, namespace []string, key string) error
	Search(ctx context.Context, q Query) ([]Item, error)
	// ListNamespaces returns the distinct namespaces under prefix,
	// truncated to maxDepth levels (0 = full depth), sorted.
	ListNamespaces(ctx context.Context, prefix []string, maxDepth int) ([][]string, error)
}

// ErrNotFound reports a missing item.
var ErrNotFound = errors.New("kvstore: not found")

// Embedder turns texts into vectors for semantic search.
type Embedder interface {
	Embed(ctx context.Context, texts []string) ([][]float32, error)
}

// Index configures what Put embeds: Fields are top-level field names
// ("$" or empty = the whole value).
type Index struct {
	Embed  Embedder
	Fields []string
}

// PutOption tunes one Put.
type PutOption func(*putOpts)

type putOpts struct {
	fields []string
	skip   bool
	ttl    *time.Duration
}

// TTL makes the item expire d after this Put (and after each read when
// the store refreshes on read); 0 = never, overriding the store default.
func TTL(d time.Duration) PutOption { return func(o *putOpts) { o.ttl = &d } }

// TTLConfig is a store's item lifetime policy (LangGraph's TTLConfig).
type TTLConfig struct {
	// Default lifetime of items put without a TTL option (0 = never).
	Default time.Duration
	// RefreshOnRead: Get and Search push the expiry of the items they
	// return d further (d = the item's TTL).
	RefreshOnRead bool
}

// ItemTTL is the lifetime Put gives an item under c and opts (0 = none).
func (c TTLConfig) ItemTTL(opts ...PutOption) time.Duration {
	var o putOpts
	for _, f := range opts {
		f(&o)
	}
	if o.ttl != nil {
		return max(*o.ttl, 0)
	}
	return c.Default
}

// Option configures a store (NewMemory, storekv.New).
type Option func(*Options)

// Options are a store's settings.
type Options struct{ TTL TTLConfig }

// WithTTL sets the store's TTL policy.
func WithTTL(c TTLConfig) Option { return func(o *Options) { o.TTL = c } }

// OptionsOf applies opts.
func OptionsOf(opts ...Option) Options {
	var o Options
	for _, f := range opts {
		f(&o)
	}
	return o
}

// Sweeper is implemented by stores that delete expired items on demand.
type Sweeper interface {
	// Sweep deletes the items expired by now and reports how many.
	Sweep(ctx context.Context) (int, error)
}

// SweepEvery runs s.Sweep every interval until ctx ends (LangGraph's
// sweep_interval_minutes); errors are retried at the next tick.
func SweepEvery(ctx context.Context, s Sweeper, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			_, _ = s.Sweep(ctx)
		}
	}
}

// Expired reports whether it has expired at now.
func (it Item) Expired(now time.Time) bool {
	return !it.ExpiresAt.IsZero() && !now.Before(it.ExpiresAt)
}

// IndexFields embeds these fields of this item instead of the store's.
func IndexFields(fields ...string) PutOption { return func(o *putOpts) { o.fields = fields } }

// NoIndex stores the item without making it searchable by meaning.
func NoIndex() PutOption { return func(o *putOpts) { o.skip = true } }

// MaxLen bounds the joined namespace and the key (characters), so every
// backend can index them.
const MaxLen = 191

// Validate checks a namespace and key: at least one label, no empty label,
// none containing "/" (the storage separator), both within MaxLen.
func Validate(namespace []string, key string) error {
	if len(namespace) == 0 {
		return errors.New("kvstore: empty namespace")
	}
	for _, l := range namespace {
		if l == "" || strings.Contains(l, "/") {
			return errors.New("kvstore: namespace labels must be non-empty and contain no '/'")
		}
	}
	if key == "" {
		return errors.New("kvstore: empty key")
	}
	if len([]rune(strings.Join(namespace, "/"))) > MaxLen || len([]rune(key)) > MaxLen {
		return fmt.Errorf("kvstore: namespace and key are limited to %d characters each", MaxLen)
	}
	return nil
}

// EncodeValue encodes v as a JSON object.
func EncodeValue(v any) (json.RawMessage, error) {
	raw, ok := v.(json.RawMessage)
	if !ok {
		var err error
		if raw, err = json.Marshal(v); err != nil {
			return nil, err
		}
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return nil, errors.New("kvstore: value must be a JSON object")
	}
	return raw, nil
}

// IndexText is the text Put embeds for value: the named top-level fields
// (strings as is, other values as JSON), or the whole value. "" = nothing
// to index.
func IndexText(value json.RawMessage, fields []string, opts ...PutOption) string {
	var o putOpts
	for _, f := range opts {
		f(&o)
	}
	if o.skip {
		return ""
	}
	if o.fields != nil {
		fields = o.fields
	}
	if len(fields) == 0 || slices.Contains(fields, "$") {
		return string(value)
	}
	var obj map[string]json.RawMessage
	_ = json.Unmarshal(value, &obj)
	var parts []string
	for _, f := range fields {
		v, ok := obj[f]
		if !ok {
			continue
		}
		var s string
		if json.Unmarshal(v, &s) != nil {
			s = string(v)
		}
		parts = append(parts, s)
	}
	return strings.Join(parts, "\n")
}

// HasPrefix reports whether namespace starts with prefix.
func HasPrefix(namespace, prefix []string) bool {
	return len(namespace) >= len(prefix) && slices.Equal(namespace[:len(prefix)], prefix)
}

// Matches reports whether value's top-level fields equal filter's.
func Matches(value json.RawMessage, filter map[string]any) bool {
	if len(filter) == 0 {
		return true
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(value, &obj) != nil {
		return false
	}
	for k, want := range filter {
		got, ok := obj[k]
		if !ok {
			return false
		}
		w, err := json.Marshal(want)
		if err != nil || !jsonEqual(got, w) {
			return false
		}
	}
	return true
}

func jsonEqual(a, b json.RawMessage) bool {
	var x, y any
	if json.Unmarshal(a, &x) != nil || json.Unmarshal(b, &y) != nil {
		return false
	}
	xa, _ := json.Marshal(x)
	ya, _ := json.Marshal(y)
	return string(xa) == string(ya)
}

// Cosine is the cosine similarity of two vectors (0 when either is zero
// or their lengths differ).
func Cosine(a, b []float32) float64 {
	if len(a) != len(b) || len(a) == 0 {
		return 0
	}
	var dot, na, nb float64
	for i := range a {
		dot += float64(a[i]) * float64(b[i])
		na += float64(a[i]) * float64(a[i])
		nb += float64(b[i]) * float64(b[i])
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return dot / (math.Sqrt(na) * math.Sqrt(nb))
}

// KeywordScore is the share of query words (case-insensitive) found in
// text — the ranking without an Embedder.
func KeywordScore(query, text string) float64 {
	words := strings.Fields(strings.ToLower(query))
	if len(words) == 0 {
		return 0
	}
	text = strings.ToLower(text)
	n := 0
	for _, w := range words {
		if strings.Contains(text, w) {
			n++
		}
	}
	return float64(n) / float64(len(words))
}

// Page applies a Query's ranking and paging to candidate items whose
// index text (and vector, when vecs is set) are aligned by position. The
// stores share it so they order the same way.
func Page(ctx context.Context, q Query, items []Item, texts []string, vecs [][]float32, embed Embedder) ([]Item, error) {
	var keep []int
	for i, it := range items {
		if HasPrefix(it.Namespace, q.Prefix) && Matches(it.Value, q.Filter) {
			keep = append(keep, i)
		}
	}
	switch {
	case q.Query == "":
		slices.SortStableFunc(keep, func(a, b int) int { return items[b].UpdatedAt.Compare(items[a].UpdatedAt) })
	default:
		var qv []float32
		if embed != nil {
			out, err := embed.Embed(ctx, []string{q.Query})
			if err != nil {
				return nil, err
			}
			if len(out) == 1 {
				qv = out[0]
			}
		}
		var scored []int
		for _, i := range keep {
			var s float64
			if qv != nil && vecs != nil && vecs[i] != nil {
				s = Cosine(qv, vecs[i])
			} else if texts[i] != "" {
				s = KeywordScore(q.Query, texts[i])
			}
			if s > 0 {
				items[i].Score = s
				scored = append(scored, i)
			}
		}
		keep = scored
		slices.SortStableFunc(keep, func(a, b int) int {
			if c := cmpFloat(items[b].Score, items[a].Score); c != 0 {
				return c
			}
			return items[b].UpdatedAt.Compare(items[a].UpdatedAt)
		})
	}
	limit := q.Limit
	if limit <= 0 {
		limit = 10
	}
	if q.Offset >= len(keep) {
		return nil, nil
	}
	keep = keep[q.Offset:min(len(keep), q.Offset+limit)]
	out := make([]Item, len(keep))
	for j, i := range keep {
		out[j] = items[i]
	}
	return out, nil
}

func cmpFloat(a, b float64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// Namespaces truncates namespaces under prefix to maxDepth, deduplicated
// and sorted.
func Namespaces(all [][]string, prefix []string, maxDepth int) [][]string {
	seen := map[string]bool{}
	var out [][]string
	for _, ns := range all {
		if !HasPrefix(ns, prefix) {
			continue
		}
		if maxDepth > 0 && len(ns) > maxDepth {
			ns = ns[:maxDepth]
		}
		k := strings.Join(ns, "/")
		if !seen[k] {
			seen[k] = true
			out = append(out, slices.Clone(ns))
		}
	}
	slices.SortFunc(out, func(a, b []string) int { return strings.Compare(strings.Join(a, "/"), strings.Join(b, "/")) })
	return out
}
