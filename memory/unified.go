package memory

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/agent/contextplan"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/kv"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

// MemoryKind classifies unified memory items.
type MemoryKind string

const (
	MemoryFact       MemoryKind = "fact"
	MemoryPreference MemoryKind = "preference"
	MemoryEpisode    MemoryKind = "episode"
	MemoryProcedure  MemoryKind = "procedure"
)

// Ref identifies the thread log entry a memory came from.
type Ref struct {
	Thread string `json:"thread,omitempty"`
	Entry  string `json:"entry,omitempty"`
}

// Item is one unified memory.
type Item struct {
	ID         string     `json:"id"`
	Scope      string     `json:"scope"`
	Kind       MemoryKind `json:"kind"`
	Content    string     `json:"content"`
	Categories []string   `json:"categories,omitempty"`
	Importance float64    `json:"importance"`
	Source     Ref        `json:"source,omitempty"`
	Created    time.Time  `json:"created"`
	LastUsed   time.Time  `json:"last_used"`
	UseCount   int        `json:"use_count"`
	Conflict   bool       `json:"conflict,omitempty"`
}

// Memory is the unified scoped memory surface.
type Memory interface {
	Remember(ctx context.Context, content string, opts ...RememberOption) (Item, error)
	Recall(ctx context.Context, query string, opts ...RecallOption) ([]Item, error)
	Extract(ctx context.Context, msgs []schema.Message) ([]Item, error)
	Forget(ctx context.Context, ids ...string) error
}

// RecallWeights tune Recall scoring.
type RecallWeights struct{ Similarity, Recency, Importance, Use float64 }

// SkillDocument is a distilled procedural memory ready for a host skill catalog.
type SkillDocument struct {
	Name         string   `json:"name"`
	Description  string   `json:"description"`
	Instructions string   `json:"instructions"`
	Sources      []string `json:"sources,omitempty"`
}

// SkillWriter persists a distilled skill. Hosts decide whether it becomes
// active immediately or waits for evaluation approval. Writes should be
// idempotent for the same document because a crash can repeat a maintenance pass.
type SkillWriter interface {
	WriteSkill(ctx context.Context, sk SkillDocument) error
}

// Unified stores Memory items in kv under hierarchical scope namespaces.
type Unified struct {
	mu    sync.Mutex
	Store kv.Store
	// Scope is the instance's default write scope (default /); hosts
	// serving multiple users or agents normally use one Unified per scope.
	Scope string
	// Infer, when set, classifies writes and extracts conversation memories.
	Infer model.Model
	// Now is testable time.
	Now func() time.Time
	// Weights tune Recall; zero uses Similarity 1, Recency .25, Importance .35, Use .1.
	Weights RecallWeights
	// Skills, when set, receives procedures distilled by Organize.
	Skills SkillWriter
	// Maintenance thresholds; zero uses 180 days, importance .2, use count 2.
	ForgetAfter   time.Duration
	MinImportance float64
	MinUseCount   int
}

func (m *Unified) now() time.Time {
	if m.Now != nil {
		return m.Now()
	}
	return time.Now().UTC()
}

func cleanScope(scope string) ([]string, error) {
	if scope == "" {
		scope = "/"
	}
	if !strings.HasPrefix(scope, "/") {
		return nil, errors.New("memory: scope must start with /")
	}
	parts := strings.Split(strings.Trim(scope, "/"), "/")
	if parts[0] == "" {
		return nil, nil
	}
	for _, p := range parts {
		if p == "" {
			return nil, errors.New("memory: scope contains an empty label")
		}
	}
	return parts, nil
}

func scopeOf(parts []string) string {
	if len(parts) == 0 {
		return "/"
	}
	return "/" + strings.Join(parts, "/")
}

func namespace(scope string) ([]string, error) {
	parts, err := cleanScope(scope)
	if err != nil {
		return nil, err
	}
	return append([]string{"memory"}, parts...), nil
}

func putMemory(ctx context.Context, st kv.Store, ns []string, it Item) error {
	return st.Put(ctx, ns, it.ID, it, kv.IndexFields("content", "kind", "categories"))
}

func (m *Unified) putExistingMemory(ctx context.Context, ns []string, it Item) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, err := m.Store.Get(ctx, ns, it.ID); err != nil {
		if errors.Is(err, kv.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	if err := putMemory(ctx, m.Store, ns, it); err != nil {
		return false, err
	}
	return true, nil
}

func (m *Unified) deleteMemory(ctx context.Context, ns []string, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.Store.Delete(ctx, ns, id)
}

type rememberOpts struct {
	scope      string
	kind       MemoryKind
	categories []string
	importance float64
	source     Ref
	infer      bool
	kindSet    bool
	catsSet    bool
	impSet     bool
}

// RememberOption configures Remember.
type RememberOption func(*rememberOpts)

func RememberScope(scope string) RememberOption { return func(o *rememberOpts) { o.scope = scope } }
func RememberKind(kind MemoryKind) RememberOption {
	return func(o *rememberOpts) { o.kind = kind; o.kindSet = true }
}
func RememberCategories(v ...string) RememberOption {
	return func(o *rememberOpts) { o.categories = v; o.catsSet = true }
}
func RememberImportance(v float64) RememberOption {
	return func(o *rememberOpts) { o.importance = v; o.impSet = true }
}
func RememberSource(r Ref) RememberOption { return func(o *rememberOpts) { o.source = r } }
func WithoutInference() RememberOption    { return func(o *rememberOpts) { o.infer = false } }

// Remember implements Memory.
func (m *Unified) Remember(ctx context.Context, content string, opts ...RememberOption) (Item, error) {
	if m.Store == nil {
		return Item{}, errors.New("memory: nil kv store")
	}
	content = strings.TrimSpace(content)
	if content == "" {
		return Item{}, errors.New("memory: empty content")
	}
	o := rememberOpts{scope: m.Scope, importance: .5, infer: true}
	if o.scope == "" {
		o.scope = "/"
	}
	for _, f := range opts {
		f(&o)
	}
	if o.kind == "" {
		o.kind = MemoryFact
	}
	switch o.kind {
	case MemoryFact, MemoryPreference, MemoryEpisode, MemoryProcedure:
	default:
		return Item{}, fmt.Errorf("memory: unknown kind %q", o.kind)
	}
	inferred := false
	if o.infer && m.Infer != nil && !(o.kindSet && o.catsSet && o.impSet) {
		kind, cats, imp, err := m.inferMetadata(ctx, content)
		if err == nil {
			inferred = true
			if !o.kindSet {
				o.kind = kind
			}
			if !o.catsSet {
				o.categories = cats
			}
			o.importance = imp
		}
	}
	if !inferred {
		kind, imp := ruleKind(content)
		if !o.kindSet {
			o.kind = kind
		}
		if !o.impSet {
			o.importance = imp
		}
	}
	if math.IsNaN(o.importance) || math.IsInf(o.importance, 0) {
		return Item{}, errors.New("memory: importance must be finite")
	}
	ns, err := namespace(o.scope)
	if err != nil {
		return Item{}, err
	}
	now := m.now()
	it := Item{ID: id.New("mem"), Scope: scopeOf(ns[1:]), Kind: o.kind, Content: content,
		Categories: append([]string(nil), o.categories...), Importance: max(0, min(1, o.importance)), Source: o.source, Created: now, LastUsed: now}
	if err := putMemory(ctx, m.Store, ns, it); err != nil {
		return Item{}, err
	}
	return it, nil
}

func ruleKind(content string) (MemoryKind, float64) {
	l := strings.ToLower(content)
	procedure := strings.Contains(l, "how to") || strings.Contains(l, "step ") || strings.Contains(l, "first ") || strings.Contains(content, "步骤") || strings.Contains(content, "流程")
	preference := strings.Contains(l, "prefer") || strings.Contains(l, "favorite") || strings.Contains(content, "偏好") || strings.Contains(content, "喜欢")
	episode := strings.Contains(l, "yesterday") || strings.Contains(l, "last week") || strings.Contains(content, "昨天") || strings.Contains(content, "当时")
	switch {
	case procedure:
		return MemoryProcedure, .65
	case preference:
		return MemoryPreference, .6
	case episode:
		return MemoryEpisode, .55
	default:
		return MemoryFact, .5
	}
}

func (m *Unified) inferMetadata(ctx context.Context, content string) (MemoryKind, []string, float64, error) {
	prompt := "Classify this memory. Return only JSON: {\"kind\":\"fact|preference|episode|procedure\",\"categories\":[string],\"importance\":0..1}.\nMemory: " + content
	msg, err := callModel(ctx, m.Infer, prompt)
	if err != nil {
		return MemoryFact, nil, 0, err
	}
	var out struct {
		Kind       MemoryKind `json:"kind"`
		Categories []string   `json:"categories"`
		Importance *float64   `json:"importance"`
	}
	if err := json.Unmarshal([]byte(jsonObject(schema.Text(msg.Content))), &out); err != nil {
		return MemoryFact, nil, 0, err
	}
	switch out.Kind {
	case MemoryFact, MemoryPreference, MemoryEpisode, MemoryProcedure:
	default:
		out.Kind = MemoryFact
	}
	importance := .5
	if out.Importance != nil {
		importance = *out.Importance
	}
	return out.Kind, out.Categories, max(0, min(1, importance)), nil
}

func jsonObject(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.Index(s, "{"); i >= 0 {
		if j := strings.LastIndex(s, "}"); j > i {
			return s[i : j+1]
		}
	}
	return s
}

type recallOpts struct {
	scope     string
	limit     int
	depth     int
	updateUse bool
}

// RecallOption configures Recall.
type RecallOption func(*recallOpts)

func RecallScope(scope string) RecallOption { return func(o *recallOpts) { o.scope = scope } }
func RecallLimit(n int) RecallOption        { return func(o *recallOpts) { o.limit = n } }
func RecallDepth(n int) RecallOption        { return func(o *recallOpts) { o.depth = n } }
func WithoutUseUpdate() RecallOption        { return func(o *recallOpts) { o.updateUse = false } }

// Recall implements Memory: it searches only the selected scope and ancestors.
func (m *Unified) Recall(ctx context.Context, query string, opts ...RecallOption) ([]Item, error) {
	if m.Store == nil {
		return nil, errors.New("memory: nil kv store")
	}
	o := recallOpts{scope: "/", limit: 10, updateUse: true}
	for _, f := range opts {
		f(&o)
	}
	parts, err := cleanScope(o.scope)
	if err != nil {
		return nil, err
	}
	allowed := map[string]bool{}
	for i := 0; i <= len(parts); i++ {
		allowed[scopeOf(parts[:i])] = true
	}
	var kvs []kv.Item
	for i := 0; i <= len(parts); i++ {
		scope := scopeOf(parts[:i])
		for offset := 0; ; offset += 500 {
			page, err := m.Store.Search(ctx, kv.Query{Prefix: []string{"memory"}, Query: query, Filter: map[string]any{"scope": scope}, Limit: 500, Offset: offset})
			if err != nil {
				return nil, err
			}
			kvs = append(kvs, page...)
			if len(page) < 500 {
				break
			}
		}
	}
	type hit struct {
		item  Item
		score float64
	}
	hits := []hit{}
	for _, k := range kvs {
		var it Item
		if k.Decode(&it) != nil || !allowed[it.Scope] {
			continue
		}
		w := m.Weights
		if w.Similarity == 0 && w.Recency == 0 && w.Importance == 0 && w.Use == 0 {
			w.Similarity = 1
			w.Recency = .25
			w.Importance = .35
			w.Use = .1
		}
		age := m.now().Sub(it.LastUsed).Hours() / 24
		recency := 1 / (1 + math.Max(age, 0))
		use := 0.0
		if it.UseCount > 0 {
			use = math.Log1p(float64(it.UseCount))
		}
		score := w.Similarity*k.Score + w.Recency*recency + w.Importance*it.Importance + w.Use*use
		hits = append(hits, hit{it, score})
	}
	sort.SliceStable(hits, func(i, j int) bool {
		if hits[i].score != hits[j].score {
			return hits[i].score > hits[j].score
		}
		return hits[i].item.Created.After(hits[j].item.Created)
	})
	if o.limit <= 0 {
		o.limit = 10
	}
	if len(hits) > o.limit {
		hits = hits[:o.limit]
	}
	out := make([]Item, len(hits))
	for i, h := range hits {
		it := h.item
		if o.updateUse {
			updated := it
			updated.UseCount++
			updated.LastUsed = m.now()
			ns, err := namespace(it.Scope)
			if err != nil {
				return out[:i], err
			}
			written, err := m.putExistingMemory(ctx, ns, updated)
			if err != nil {
				return out[:i], err
			}
			if written {
				it = updated
			}
		}
		out[i] = it
	}
	if o.depth > 0 && len(out) > 0 {
		related := map[string]bool{}
		cats := map[string]bool{}
		sources := map[Ref]bool{}
		for _, it := range out {
			related[it.ID] = true
			for _, c := range it.Categories {
				cats[c] = true
			}
			if it.Source != (Ref{}) {
				sources[it.Source] = true
			}
		}
		var all []kv.Item
		for i := 0; i <= len(parts); i++ {
			scope := scopeOf(parts[:i])
			for offset := 0; ; offset += 500 {
				page, err := m.Store.Search(ctx, kv.Query{Prefix: []string{"memory"}, Filter: map[string]any{"scope": scope}, Limit: 500, Offset: offset})
				if err != nil {
					return nil, err
				}
				all = append(all, page...)
				if len(page) < 500 {
					break
				}
			}
		}
		for level := 0; level < o.depth; level++ {
			added := false
			for _, k := range all {
				var it Item
				if k.Decode(&it) != nil || related[it.ID] || !allowed[it.Scope] {
					continue
				}
				match := sources[it.Source]
				for _, c := range it.Categories {
					match = match || cats[c]
				}
				if !match {
					continue
				}
				related[it.ID] = true
				out = append(out, it)
				for _, c := range it.Categories {
					cats[c] = true
				}
				if it.Source != (Ref{}) {
					sources[it.Source] = true
				}
				added = true
			}
			if !added {
				break
			}
		}
	}
	return out, nil
}

// Extract uses Infer to turn a conversation into discrete memories and stores them in the instance scope. Malformed model entries are skipped.
func (m *Unified) Extract(ctx context.Context, msgs []schema.Message) ([]Item, error) {
	if m.Infer == nil {
		return nil, errors.New("memory: inference model required")
	}
	var b strings.Builder
	for _, msg := range msgs {
		fmt.Fprintf(&b, "%s: %s\n", msg.Role, schema.Text(msg.Content))
	}
	out, err := callModel(ctx, m.Infer, "Extract durable user facts, preferences, episodes and procedures from this conversation. Return only a JSON array of {\"content\",\"kind\",\"categories\",\"importance\"}.\n\n"+b.String())
	if err != nil {
		return nil, err
	}
	var raw []struct {
		Content    string     `json:"content"`
		Kind       MemoryKind `json:"kind"`
		Categories []string   `json:"categories"`
		Importance *float64   `json:"importance"`
	}
	if err := json.Unmarshal([]byte(jsonArray(schema.Text(out.Content))), &raw); err != nil {
		return nil, err
	}
	items := make([]Item, 0, len(raw))
	source := Ref{}
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].ID != "" {
			source.Entry = msgs[i].ID
			break
		}
	}
	base := []RememberOption{RememberSource(source)}
	if m.Scope != "" {
		base = append(base, RememberScope(m.Scope))
	}
	for _, r := range raw {
		if strings.TrimSpace(r.Content) == "" || !validMemoryKind(r.Kind) || math.IsNaN(importanceValue(r.Importance)) || math.IsInf(importanceValue(r.Importance), 0) {
			continue
		}
		opts := append([]RememberOption(nil), base...)
		importance := importanceValue(r.Importance)
		opts = append(opts, RememberKind(r.Kind), RememberCategories(r.Categories...), RememberImportance(importance))
		it, err := m.Remember(ctx, r.Content, opts...)
		if err != nil {
			return items, fmt.Errorf("memory: remember extracted item: %w", err)
		}
		items = append(items, it)
	}
	return items, nil
}

func validMemoryKind(kind MemoryKind) bool {
	switch kind {
	case MemoryFact, MemoryPreference, MemoryEpisode, MemoryProcedure:
		return true
	default:
		return false
	}
}

func importanceValue(v *float64) float64 {
	if v == nil {
		return .5
	}
	return *v
}

func jsonArray(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.Index(s, "["); i >= 0 {
		if j := strings.LastIndex(s, "]"); j > i {
			return s[i : j+1]
		}
	}
	return s
}

func callModel(ctx context.Context, m model.Model, prompt string) (*schema.Message, error) {
	stream, err := m.Stream(ctx, &model.Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: prompt}}}}})
	if err != nil {
		return nil, err
	}
	defer stream.Close()
	return model.Collect(stream, nil)
}

// Find returns one item by id.
func (m *Unified) Find(ctx context.Context, id string) (Item, bool, error) {
	nss, err := m.Store.ListNamespaces(ctx, []string{"memory"}, 0)
	if err != nil {
		return Item{}, false, err
	}
	for _, ns := range nss {
		kvitem, err := m.Store.Get(ctx, ns, id)
		if err != nil {
			if errors.Is(err, kv.ErrNotFound) {
				continue
			}
			return Item{}, false, err
		}
		var it Item
		if kvitem.Decode(&it) == nil {
			return it, true, nil
		}
	}
	return Item{}, false, nil
}

// RecordUse marks existing memories as used. It is separated from Recall so
// permission-filtering callers can account only for items they may expose.
func (m *Unified) RecordUse(ctx context.Context, ids ...string) error {
	for _, id := range ids {
		it, ok, err := m.Find(ctx, id)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		it.UseCount++
		it.LastUsed = m.now()
		ns, err := namespace(it.Scope)
		if err != nil {
			return err
		}
		if _, err := m.putExistingMemory(ctx, ns, it); err != nil {
			return err
		}
	}
	return nil
}

// Forget implements Memory.
func (m *Unified) Forget(ctx context.Context, ids ...string) error {
	for _, id := range ids {
		it, ok, err := m.Find(ctx, id)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("memory: %s not found", id)
		}
		ns, _ := namespace(it.Scope)
		if err := m.deleteMemory(ctx, ns, id); err != nil {
			return err
		}
	}
	return nil
}

// OrganizeReport summarizes one idempotent maintenance pass.
type OrganizeReport struct{ Merged, Forgotten, Conflicts, Skills int }

// Organize merges exact duplicates, marks inexpensive contradiction candidates,
// and forgets old low-value items. Hosts can run it from a durable scheduled task.
func (m *Unified) Organize(ctx context.Context, scope string) (OrganizeReport, error) {
	parts, err := cleanScope(scope)
	if err != nil {
		return OrganizeReport{}, err
	}
	prefix := append([]string{"memory"}, parts...)
	var kvs []kv.Item
	for offset := 0; ; offset += 500 {
		page, err := m.Store.Search(ctx, kv.Query{Prefix: prefix, Limit: 500, Offset: offset})
		if err != nil {
			return OrganizeReport{}, err
		}
		kvs = append(kvs, page...)
		if len(page) < 500 {
			break
		}
	}
	groups := map[string][]Item{}
	var keys []string
	for _, k := range kvs {
		var it Item
		if k.Decode(&it) != nil {
			continue
		}
		norm := strings.ToLower(strings.Join(strings.Fields(it.Content), " "))
		key := it.Scope + "\n" + norm
		if _, ok := groups[key]; !ok {
			keys = append(keys, key)
		}
		groups[key] = append(groups[key], it)
	}
	items := make([]Item, 0, len(groups))
	var r OrganizeReport
	for _, key := range keys {
		group := groups[key]
		best := mergeMemoryGroup(group)
		if len(group) > 1 {
			ns, err := namespace(best.Scope)
			if err != nil {
				return r, err
			}
			if _, err := m.putExistingMemory(ctx, ns, best); err != nil {
				return r, err
			}
		}
		for _, it := range group {
			if it.ID == best.ID {
				continue
			}
			ns, err := namespace(it.Scope)
			if err != nil {
				return r, err
			}
			if err := m.deleteMemory(ctx, ns, it.ID); err != nil {
				return r, err
			}
			r.Merged++
		}
		forgetAfter := m.ForgetAfter
		if forgetAfter == 0 {
			forgetAfter = 180 * 24 * time.Hour
		}
		minImportance := m.MinImportance
		if minImportance == 0 {
			minImportance = .2
		}
		minUse := m.MinUseCount
		if minUse == 0 {
			minUse = 2
		}
		if m.now().Sub(best.LastUsed) > forgetAfter && best.Importance < minImportance && best.UseCount < minUse {
			ns, err := namespace(best.Scope)
			if err != nil {
				return r, err
			}
			if err := m.deleteMemory(ctx, ns, best.ID); err != nil {
				return r, err
			}
			r.Forgotten++
			continue
		}
		items = append(items, best)
	}
	if m.Infer != nil && len(items) > 1 {
		var prompt strings.Builder
		prompt.WriteString("Find direct contradictions among the JSON memories below. Return only a JSON array of the IDs that conflict, or [].\n")
		rows := make([]map[string]any, 0, len(items))
		for _, it := range items {
			rows = append(rows, map[string]any{"id": it.ID, "scope": it.Scope, "kind": it.Kind, "content": it.Content})
		}
		data, _ := json.Marshal(rows)
		prompt.Write(data)
		msg, err := callModel(ctx, m.Infer, prompt.String())
		if err != nil {
			return r, err
		}
		var ids []string
		if err := json.Unmarshal([]byte(jsonArray(schema.Text(msg.Content))), &ids); err != nil {
			return r, fmt.Errorf("memory: conflict detection reply: %w", err)
		}
		mark := map[string]bool{}
		for _, id := range ids {
			mark[id] = true
		}
		for _, it := range items {
			if mark[it.ID] && !it.Conflict {
				it.Conflict = true
				ns, err := namespace(it.Scope)
				if err != nil {
					return r, err
				}
				written, err := m.putExistingMemory(ctx, ns, it)
				if err != nil {
					return r, err
				}
				if written {
					r.Conflicts++
				}
			}
		}
	}
	if m.Skills != nil && m.Infer != nil {
		ckey := skillCandidatesKey(items)
		ns := []string{"memory-system", "skills"}
		stateKey := "candidates-" + ckey
		_, stateErr := m.Store.Get(ctx, ns, stateKey)
		switch {
		case stateErr == nil:
		case errors.Is(stateErr, kv.ErrNotFound):
			sk, ok, err := inferSkill(ctx, m.Infer, items)
			if err != nil {
				return r, err
			}
			wrote := false
			if ok {
				sum := sha256.Sum256([]byte(sk.Name + "\x00" + sk.Instructions))
				key := hex.EncodeToString(sum[:16])
				if _, err := m.Store.Get(ctx, ns, key); errors.Is(err, kv.ErrNotFound) {
					if err := m.Skills.WriteSkill(ctx, sk); err != nil {
						return r, err
					}
					marker := map[string]any{"name": sk.Name, "sources": sk.Sources}
					if err := m.Store.Put(ctx, ns, key, marker, kv.NoIndex()); err != nil {
						return r, err
					}
					r.Skills++
					wrote = true
				} else if err != nil {
					return r, err
				}
			}
			state := map[string]any{"distilled": wrote, "skill": ""}
			if wrote {
				state["skill"] = sk.Name
			}
			if err := m.Store.Put(ctx, ns, stateKey, state, kv.NoIndex()); err != nil {
				return r, err
			}
		default:
			return r, stateErr
		}
	}
	return r, nil
}

func mergeMemoryGroup(group []Item) Item {
	best := group[0]
	for _, it := range group[1:] {
		if betterMemory(it, best) {
			best = it
		}
	}
	merged := best
	cats := map[string]bool{}
	for _, it := range group {
		if it.Created.Before(merged.Created) {
			merged.Created = it.Created
		}
		if it.LastUsed.After(merged.LastUsed) {
			merged.LastUsed = it.LastUsed
		}
		if it.Importance > merged.Importance {
			merged.Importance = it.Importance
		}
		if it.UseCount > merged.UseCount {
			merged.UseCount = it.UseCount
		}
		merged.Conflict = merged.Conflict || it.Conflict
		for _, c := range it.Categories {
			cats[c] = true
		}
	}
	if len(cats) > 0 {
		merged.Categories = make([]string, 0, len(cats))
		for c := range cats {
			merged.Categories = append(merged.Categories, c)
		}
		sort.Strings(merged.Categories)
	}
	return merged
}

func betterMemory(a, b Item) bool {
	if a.Importance != b.Importance {
		return a.Importance > b.Importance
	}
	if a.UseCount != b.UseCount {
		return a.UseCount > b.UseCount
	}
	if !a.Created.Equal(b.Created) {
		return a.Created.After(b.Created)
	}
	return a.ID < b.ID
}

func skillCandidatesKey(items []Item) string {
	ids := make([]string, 0, len(items))
	byID := map[string]Item{}
	for _, it := range items {
		if it.Kind == MemoryProcedure || it.Kind == MemoryEpisode {
			ids = append(ids, it.ID)
			byID[it.ID] = it
		}
	}
	sort.Strings(ids)
	h := sha256.New()
	for _, id := range ids {
		it := byID[id]
		h.Write([]byte(id))
		h.Write([]byte{0})
		h.Write([]byte(it.Kind))
		h.Write([]byte{0})
		h.Write([]byte(it.Content))
		h.Write([]byte{0})
		h.Write([]byte(fmt.Sprintf("%d", it.UseCount)))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil)[:16])
}

func inferSkill(ctx context.Context, infer model.Model, items []Item) (SkillDocument, bool, error) {
	var candidates []Item
	for _, it := range items {
		if it.Kind == MemoryProcedure || it.Kind == MemoryEpisode {
			candidates = append(candidates, it)
		}
	}
	if len(candidates) < 2 {
		return SkillDocument{}, false, nil
	}
	var prompt strings.Builder
	prompt.WriteString("Decide whether the JSON memories below show one repeatedly successful operation procedure worth distilling into a reusable skill. Return only null, or JSON {\"name\",\"description\",\"instructions\",\"sources\"}. Name must be lowercase words separated by hyphens. Do not invent credentials or commands not present in the memories.\n")
	rows := make([]map[string]any, 0, len(candidates))
	for _, it := range candidates {
		rows = append(rows, map[string]any{"id": it.ID, "kind": it.Kind, "use_count": it.UseCount, "content": it.Content})
	}
	data, _ := json.Marshal(rows)
	prompt.Write(data)
	msg, err := callModel(ctx, infer, prompt.String())
	if err != nil {
		return SkillDocument{}, false, err
	}
	text := strings.TrimSpace(schema.Text(msg.Content))
	if text == "" || strings.HasPrefix(text, "null") {
		return SkillDocument{}, false, nil
	}
	var sk SkillDocument
	if err := json.Unmarshal([]byte(jsonObject(text)), &sk); err != nil {
		return SkillDocument{}, false, fmt.Errorf("memory: skill distillation reply: %w", err)
	}
	if !validSkillName(sk.Name) || sk.Instructions == "" || len(sk.Instructions) > 16384 {
		return SkillDocument{}, false, nil
	}
	return sk, true, nil
}

func validSkillName(name string) bool {
	if len(name) == 0 || len(name) > 64 {
		return false
	}
	for _, r := range name {
		if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-') {
			return false
		}
	}
	return true
}

// OrganizeWorkflow is the durable maintenance task. Host schedulers invoke it on
// their cadence; the whole pass is memoized as one durable step.
func OrganizeWorkflow(m *Unified, scope string) func(durable.Ctx) (OrganizeReport, error) {
	return func(c durable.Ctx) (OrganizeReport, error) {
		return durable.Step(c, "memory-organize", func(ctx context.Context) (OrganizeReport, error) {
			return m.Organize(ctx, scope)
		})
	}
}

// ScopeAccess decides which hierarchical scopes one call may use.
type ScopeAccess interface {
	CanRead(scope string) bool
	CanWrite(scope string) bool
}

// ScopeAccessResolver derives memory permissions from the tool call, like
// the legacy memory.Access host hook. Nil means unrestricted.
type ScopeAccessResolver func(ctx context.Context, c tool.Call) ScopeAccess

// StaticScopeAccess uses one policy for every call.
func StaticScopeAccess(access ScopeAccess) ScopeAccessResolver {
	return func(context.Context, tool.Call) ScopeAccess { return access }
}

type unifiedToolOptions struct {
	defaultScope string
	resolve      ScopeAccessResolver
}

// ToolOption configures Tools.
type ToolOption func(*unifiedToolOptions)

// ToolDefaultScope sets the scope used when a tool call does not pass one.
func ToolDefaultScope(scope string) ToolOption {
	return func(o *unifiedToolOptions) { o.defaultScope = scope }
}

// ToolAccess sets the per-call scope permission resolver.
func ToolAccess(resolve ScopeAccessResolver) ToolOption {
	return func(o *unifiedToolOptions) { o.resolve = resolve }
}

func resolveAccess(ctx context.Context, c tool.Call, resolve ScopeAccessResolver) ScopeAccess {
	if resolve == nil {
		return nil
	}
	return resolve(ctx, c)
}

func recordVisibleUse(ctx context.Context, m Memory, items []Item) {
	if len(items) == 0 {
		return
	}
	recorder, ok := m.(interface {
		RecordUse(context.Context, ...string) error
	})
	if !ok {
		return
	}
	ids := make([]string, len(items))
	for i, it := range items {
		ids[i] = it.ID
	}
	_ = recorder.RecordUse(ctx, ids...)
}

// Tools returns memory_remember, memory_recall and memory_forget.
func Tools(m Memory, opts ...ToolOption) []tool.Tool {
	cfg := unifiedToolOptions{defaultScope: "/"}
	for _, f := range opts {
		f(&cfg)
	}
	defaultScope, resolve := cfg.defaultScope, cfg.resolve
	remember := tool.Func(tool.Spec{Name: "memory_remember", Version: "1", Effect: tool.EffectExternalWrite, Description: "Remember a durable fact, preference, episode or procedure.", InputSchema: json.RawMessage(`{"type":"object","properties":{"content":{"type":"string","maxLength":8192},"scope":{"type":"string"}},"required":["content"],"additionalProperties":false}`)}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var in struct{ Content, Scope string }
		if err := json.Unmarshal(c.Input, &in); err != nil {
			return tool.TextResult("bad input: "+err.Error(), true), nil
		}
		if in.Scope == "" {
			in.Scope = defaultScope
		}
		access := resolveAccess(ctx, c, resolve)
		if access != nil && !access.CanWrite(in.Scope) {
			return tool.TextResult("memory scope is not writable", true), nil
		}
		it, err := m.Remember(ctx, in.Content, RememberScope(in.Scope))
		if err != nil {
			return tool.TextResult("memory remember: "+err.Error(), true), nil
		}
		return tool.TextResult("memory "+it.ID+" saved", false), nil
	})
	recall := tool.Func(tool.Spec{Name: "memory_recall", Version: "1", Effect: tool.EffectReadOnly, Description: "Recall relevant scoped memories.", InputSchema: json.RawMessage(`{"type":"object","properties":{"query":{"type":"string"},"scope":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":50}},"required":["query"],"additionalProperties":false}`)}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var in struct {
			Query, Scope string
			Limit        int
		}
		if err := json.Unmarshal(c.Input, &in); err != nil {
			return tool.TextResult("bad input: "+err.Error(), true), nil
		}
		if in.Scope == "" {
			in.Scope = defaultScope
		}
		access := resolveAccess(ctx, c, resolve)
		if access != nil && !access.CanRead(in.Scope) {
			return tool.TextResult("memory scope is not readable", true), nil
		}
		items, err := m.Recall(ctx, in.Query, RecallScope(in.Scope), RecallLimit(in.Limit), WithoutUseUpdate())
		if err != nil {
			return tool.TextResult("memory recall: "+err.Error(), true), nil
		}
		if access != nil {
			visible := items[:0]
			for _, it := range items {
				if access.CanRead(it.Scope) {
					visible = append(visible, it)
				}
			}
			items = visible
		}
		recordVisibleUse(ctx, m, items)
		if len(items) == 0 {
			return tool.TextResult("no memories matched", false), nil
		}
		var b strings.Builder
		for _, it := range items {
			fmt.Fprintf(&b, "[%s] (%s,%s) %s\n", it.ID, it.Scope, it.Kind, it.Content)
		}
		return tool.TextResult(strings.TrimRight(b.String(), "\n"), false), nil
	})
	forget := tool.Func(tool.Spec{Name: "memory_forget", Version: "1", Effect: tool.EffectExternalWrite, Description: "Forget a memory by id.", InputSchema: json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"}},"required":["id"],"additionalProperties":false}`)}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var in struct{ ID string }
		if err := json.Unmarshal(c.Input, &in); err != nil {
			return tool.TextResult("bad input: "+err.Error(), true), nil
		}
		access := resolveAccess(ctx, c, resolve)
		if access != nil {
			f, ok := m.(interface {
				Find(context.Context, string) (Item, bool, error)
			})
			if !ok {
				return tool.TextResult("memory forget requires a memory implementation that can check scope", true), nil
			}
			it, found, err := f.Find(ctx, in.ID)
			if err != nil {
				return tool.TextResult("memory forget: "+err.Error(), true), nil
			}
			if !found || !access.CanWrite(it.Scope) {
				return tool.TextResult("memory "+in.ID+" not found", true), nil
			}
		}
		if err := m.Forget(ctx, in.ID); err != nil {
			return tool.TextResult("memory forget: "+err.Error(), true), nil
		}
		return tool.TextResult("memory "+in.ID+" forgotten", false), nil
	})
	return []tool.Tool{remember, recall, forget}
}

// InjectPolicy controls automatic recall injection.
type InjectPolicy struct {
	Scope  string
	Limit  int
	Access ScopeAccess
}

type injector struct {
	m      Memory
	policy InjectPolicy
}

// Inject returns model middleware that recalls relevant memories before each model call.
func Inject(m Memory, p InjectPolicy) agent.Middleware { return injector{m, p} }

func (injector) Name() string { return "memory_inject" }

type injectTransform struct {
	m      Memory
	policy InjectPolicy
}

// InjectTransform is the phase-3 context-pipeline form of Inject. It records
// an auditable memory_inject decision in the context plan.
func InjectTransform(m Memory, p InjectPolicy) contextplan.Transform { return injectTransform{m, p} }

func (injectTransform) Name() string { return "memory_inject" }

func (t injectTransform) Apply(ctx context.Context, p *contextplan.Plan) error {
	query := latestUserQuery(p.Request.Messages)
	if query == "" {
		return nil
	}
	text, ok := recallInjection(ctx, t.m, t.policy, query)
	if !ok {
		return nil
	}
	before := p.Tokens()
	if p.Request.System != "" {
		p.Request.System += "\n\n"
	}
	p.Request.System += text
	p.Record(t.Name(), "inject", "system", "relevant memories", before)
	return nil
}

func (i injector) WrapModel(next agent.ModelHandler) agent.ModelHandler {
	return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
		query := latestUserQuery(req.Messages)
		if query == "" {
			return next(ctx, req)
		}
		if text, ok := recallInjection(ctx, i.m, i.policy, query); ok {
			cp := *req
			cp.Messages = append([]schema.Message(nil), req.Messages...)
			if cp.System != "" {
				cp.System += "\n\n"
			}
			cp.System += text
			req = &cp
		}
		return next(ctx, req)
	}
}

func latestUserQuery(msgs []schema.Message) string {
	for n := len(msgs) - 1; n >= 0; n-- {
		if msgs[n].Role != schema.RoleUser {
			continue
		}
		if query := schema.Text(msgs[n].Content); query != "" {
			return query
		}
	}
	return ""
}

func recallInjection(ctx context.Context, m Memory, policy InjectPolicy, query string) (string, bool) {
	if policy.Access != nil && !policy.Access.CanRead(policy.Scope) {
		return "", false
	}
	items, err := m.Recall(ctx, query, RecallScope(policy.Scope), RecallLimit(policy.Limit), WithoutUseUpdate())
	if err != nil || len(items) == 0 {
		return "", false
	}
	if policy.Access != nil {
		visible := items[:0]
		for _, it := range items {
			if policy.Access.CanRead(it.Scope) {
				visible = append(visible, it)
			}
		}
		items = visible
		if len(items) == 0 {
			return "", false
		}
	}
	recordVisibleUse(ctx, m, items)
	var b strings.Builder
	b.WriteString("Relevant memories:\n")
	for _, it := range items {
		fmt.Fprintf(&b, "- %s\n", it.Content)
	}
	return b.String(), true
}
