// Package catalog provides model metadata: context windows, modalities,
// capabilities, aliases and price cards. The embedded catalog is generated
// from models.dev by scripts/update-model-catalog; applications may load
// or merge their own entries for private deployments.
package catalog

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// Modality is one model input kind.
type Modality string

const (
	ModalityText  Modality = "text"
	ModalityImage Modality = "image"
	ModalityPDF   Modality = "pdf"
	ModalityAudio Modality = "audio"
	ModalityVideo Modality = "video"
)

// Features describes model behavior relevant to routing and request
// construction.
type Features struct {
	Tools            bool `json:"tools"`
	ParallelTools    bool `json:"parallel_tools"`
	Thinking         bool `json:"thinking"`
	StructuredOutput bool `json:"structured_output"`
	PromptCache      bool `json:"prompt_cache"`
	Vision           bool `json:"vision"`
}

// Price is a per-million-token price card, optionally tiered by input size.
type Price = model.Pricing

// Model is one catalog entry. Provider is the threads3 provider name
// ("anthropic", "openai", "gemini", "deepseek", ...), ID the provider's
// model identifier.
type Model struct {
	Provider  string     `json:"provider"`
	ID        string     `json:"id"`
	Display   string     `json:"display"`
	Context   int        `json:"context"`
	MaxOutput int        `json:"max_output"`
	Inputs    []Modality `json:"inputs"`
	Features  Features   `json:"features"`
	Price     Price      `json:"price"`
	// PriceKnown distinguishes an explicit zero price (a free model) from
	// missing price data. Nonzero rates imply known prices for compatibility
	// with hand-written catalogs that omit this field.
	PriceKnown bool       `json:"price_known,omitempty"`
	Deprecated *time.Time `json:"deprecated,omitempty"`
	Aliases    []string   `json:"aliases,omitempty"`
}

// Capabilities derives the runtime capability view of the entry.
func (m Model) Capabilities() model.Capabilities {
	return model.Capabilities{
		Tools:            m.Features.Tools,
		ParallelTools:    m.Features.ParallelTools,
		Thinking:         m.Features.Thinking,
		Images:           slices.Contains(m.Inputs, ModalityImage),
		Documents:        slices.Contains(m.Inputs, ModalityPDF),
		Audio:            slices.Contains(m.Inputs, ModalityAudio),
		Video:            slices.Contains(m.Inputs, ModalityVideo),
		MaxContext:       m.Context,
		MaxOutput:        m.MaxOutput,
		StructuredOutput: m.Features.StructuredOutput,
	}
}

// Cost computes the price of usage for this entry.
func (m Model) Cost(u schema.Usage) (float64, bool) {
	if !m.priceKnown() {
		return 0, false
	}
	return m.Price.Cost(u)
}

func (m Model) priceKnown() bool {
	p := m.Price
	return m.PriceKnown || p.InputPerMTok != 0 || p.OutputPerMTok != 0 || p.CacheReadPerMTok != 0 || p.CacheWritePerMTok != 0 || len(p.Tiers) > 0
}

// Filter selects catalog entries. Boolean fields are requirements when true.
type Filter struct {
	Provider          string
	Input             Modality
	Tools             bool
	ParallelTools     bool
	Thinking          bool
	StructuredOutput  bool
	PromptCache       bool
	Vision            bool
	IncludeDeprecated bool
}

func (f Filter) accepts(m Model) bool {
	if f.Provider != "" && !strings.EqualFold(f.Provider, m.Provider) {
		return false
	}
	if f.Input != "" && !slices.Contains(m.Inputs, f.Input) {
		return false
	}
	if f.Tools && !m.Features.Tools || f.ParallelTools && !m.Features.ParallelTools ||
		f.Thinking && !m.Features.Thinking || f.StructuredOutput && !m.Features.StructuredOutput ||
		f.PromptCache && !m.Features.PromptCache || f.Vision && !m.Features.Vision {
		return false
	}
	if !f.IncludeDeprecated && m.Deprecated != nil {
		return false
	}
	return true
}

// Catalog looks up model metadata. Implementations must be safe for
// concurrent reads.
type Catalog interface {
	Lookup(spec string) (Model, bool)
	List(filter Filter) []Model
}

type memory struct {
	models map[string]Model // lower provider + ":" + lower id
	alias  map[string]string
	ids    map[string][]string // lower bare id/alias → canonical keys
}

func key(provider, id string) string {
	return strings.ToLower(provider + ":" + id)
}

func validate(m Model) error {
	if m.Provider == "" || m.ID == "" {
		return fmt.Errorf("catalog entry requires provider and id")
	}
	if len(m.Inputs) == 0 {
		return fmt.Errorf("catalog entry %s:%s requires inputs", m.Provider, m.ID)
	}
	if m.Context < 0 || m.MaxOutput < 0 {
		return fmt.Errorf("catalog entry %s:%s has negative limits", m.Provider, m.ID)
	}
	seenAliases := map[string]bool{}
	for _, a := range m.Aliases {
		if strings.TrimSpace(a) == "" || strings.Contains(a, ":") || strings.EqualFold(a, m.ID) {
			return fmt.Errorf("catalog entry %s:%s has invalid alias %q", m.Provider, m.ID, a)
		}
		lower := strings.ToLower(a)
		if seenAliases[lower] {
			return fmt.Errorf("catalog entry %s:%s has duplicate alias %q", m.Provider, m.ID, a)
		}
		seenAliases[lower] = true
	}
	return nil
}

func newMemory(entries []Model) (Catalog, error) {
	c := &memory{models: map[string]Model{}, alias: map[string]string{}, ids: map[string][]string{}}
	exact := map[string]bool{}
	for _, m := range entries {
		exact[key(m.Provider, m.ID)] = true
	}
	for _, m := range entries {
		if err := validate(m); err != nil {
			return nil, err
		}
		k := key(m.Provider, m.ID)
		if _, dup := c.models[k]; dup {
			return nil, fmt.Errorf("duplicate catalog entry %s", k)
		}
		c.models[k] = m
		c.ids[strings.ToLower(m.ID)] = append(c.ids[strings.ToLower(m.ID)], k)
		for _, a := range m.Aliases {
			ak := key(m.Provider, a)
			if exact[ak] && ak != k {
				return nil, fmt.Errorf("catalog alias %s conflicts with a model id", ak)
			}
			if other, dup := c.alias[ak]; dup && other != k {
				return nil, fmt.Errorf("duplicate catalog alias %s", ak)
			}
			c.alias[ak] = k
			c.ids[strings.ToLower(a)] = append(c.ids[strings.ToLower(a)], k)
		}
	}
	for _, keys := range c.ids {
		slices.Sort(keys)
	}
	return c, nil
}

func (c *memory) Lookup(spec string) (Model, bool) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return Model{}, false
	}
	lower := strings.ToLower(spec)
	if strings.Contains(spec, ":") {
		if k, ok := c.alias[lower]; ok {
			lower = k
		}
		m, ok := c.models[lower]
		return m, ok
	}
	keys := c.ids[lower]
	if len(keys) == 1 {
		m, ok := c.models[keys[0]]
		return m, ok
	}
	return Model{}, false
}

func (c *memory) List(filter Filter) []Model {
	out := make([]Model, 0, len(c.models))
	for _, m := range c.models {
		if filter.accepts(m) {
			out = append(out, m)
		}
	}
	slices.SortFunc(out, func(a, b Model) int {
		if a.Provider != b.Provider {
			return strings.Compare(a.Provider, b.Provider)
		}
		return strings.Compare(a.ID, b.ID)
	})
	return out
}

type document struct {
	Version   int     `json:"version"`
	Generated string  `json:"generated"`
	Source    string  `json:"source"`
	Models    []Model `json:"models"`
}

// New validates entries and returns an in-memory catalog.
func New(entries []Model) (Catalog, error) {
	return newMemory(slices.Clone(entries))
}

// LoadCatalog reads a JSON catalog document. Unknown top-level metadata is
// ignored so newer generated files stay readable.
func LoadCatalog(r io.Reader) (Catalog, error) {
	var d document
	dec := json.NewDecoder(r)
	if err := dec.Decode(&d); err != nil {
		return nil, err
	}
	return newMemory(d.Models)
}

// Merge overlays catalogs in order: later entries replace earlier entries
// with the same provider/id. Nil catalogs are ignored. Because the result
// cannot report an error through this API, a later duplicate alias wins
// deterministically over an earlier one.
func Merge(cs ...Catalog) Catalog {
	var entries []Model
	index := map[string]int{}
	for _, c := range cs {
		if c == nil {
			continue
		}
		for _, m := range c.List(Filter{IncludeDeprecated: true}) {
			k := key(m.Provider, m.ID)
			if i, ok := index[k]; ok {
				entries[i] = m
			} else {
				index[k] = len(entries)
				entries = append(entries, m)
			}
		}
	}
	c := &memory{models: map[string]Model{}, alias: map[string]string{}, ids: map[string][]string{}}
	for _, m := range entries {
		k := key(m.Provider, m.ID)
		c.models[k] = m
	}
	for _, m := range entries {
		k := key(m.Provider, m.ID)
		c.ids[strings.ToLower(m.ID)] = append(c.ids[strings.ToLower(m.ID)], k)
		for _, a := range m.Aliases {
			c.alias[key(m.Provider, a)] = k
			c.ids[strings.ToLower(a)] = append(c.ids[strings.ToLower(a)], k)
		}
	}
	for _, keys := range c.ids {
		slices.Sort(keys)
	}
	return c
}

//go:embed models.json
var embedded string

var (
	defaultOnce sync.Once
	defaultCat  Catalog
	defaultErr  error
)

// DefaultCatalog returns the embedded generated catalog. It is read-only
// and shared by callers.
func DefaultCatalog() Catalog {
	defaultOnce.Do(func() {
		defaultCat, defaultErr = LoadCatalog(strings.NewReader(embedded))
	})
	if defaultErr != nil {
		panic("invalid embedded model catalog: " + defaultErr.Error())
	}
	return defaultCat
}

// Cost looks up spec in c and prices usage.
func Cost(c Catalog, spec string, u schema.Usage) (float64, bool) {
	if c == nil {
		return 0, false
	}
	m, ok := c.Lookup(spec)
	if !ok {
		return 0, false
	}
	return m.Cost(u)
}

type constrained struct {
	model.Model
	caps model.Capabilities
}

func (c constrained) Capabilities() model.Capabilities { return c.caps }

// Constrain wraps m with the catalog entry's metadata, taking the
// conservative intersection of advertised capabilities and the lower non-zero context/output limits.
func Constrain(m model.Model, entry Model) model.Model {
	caps := m.Capabilities()
	meta := entry.Capabilities()
	caps.Tools = caps.Tools && meta.Tools
	caps.ParallelTools = caps.ParallelTools && meta.ParallelTools
	caps.Thinking = caps.Thinking && meta.Thinking
	caps.Images = caps.Images && meta.Images
	caps.Documents = caps.Documents && meta.Documents
	caps.Audio = caps.Audio && meta.Audio
	caps.Video = caps.Video && meta.Video
	caps.StructuredOutput = caps.StructuredOutput && meta.StructuredOutput
	if meta.MaxContext > 0 && (caps.MaxContext == 0 || meta.MaxContext < caps.MaxContext) {
		caps.MaxContext = meta.MaxContext
	}
	if meta.MaxOutput > 0 && (caps.MaxOutput == 0 || meta.MaxOutput < caps.MaxOutput) {
		caps.MaxOutput = meta.MaxOutput
	}
	return constrained{Model: m, caps: caps}
}
