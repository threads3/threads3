package ext

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"

	"go.yaml.in/yaml/v3"
)

// Config is a row's extension configuration (decoded YAML / JSON).
type Config map[string]any

// Decode decodes the configuration into v (a pointer to a struct with
// json tags); unknown fields are an error.
func (c Config) Decode(v any) error {
	b, err := json.Marshal(map[string]any(c))
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	return dec.Decode(v)
}

// Factory builds an extension from its configuration.
type Factory func(cfg Config) (Extension, error)

var factories sync.Map // use → Factory

// Define registers a factory under a "use" name for profiles, once per
// process (a duplicate panics — call it from an init function or a
// package-level var).
func Define(use string, f Factory) {
	if use == "" || f == nil {
		panic("ext: Define needs a name and a factory")
	}
	if _, dup := factories.LoadOrStore(use, f); dup {
		panic(fmt.Sprintf("ext: factory %q defined twice", use))
	}
}

// Defined lists the defined factory names, sorted.
func Defined() []string {
	var out []string
	factories.Range(func(k, _ any) bool { out = append(out, k.(string)); return true })
	sort.Strings(out)
	return out
}

// Row is one extension in a profile. ID names the loaded extension (two
// rows may use the same factory under different ids).
type Row struct {
	ID      string `yaml:"id" json:"id"`
	Use     string `yaml:"use,omitempty" json:"use,omitempty"`
	Enabled *bool  `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	Config  Config `yaml:"config,omitempty" json:"config,omitempty"`
	// Capabilities are the signed grants admission checks compare with an
	// extension's declared Capabilities. They are audit/admission metadata,
	// not an in-process sandbox.
	Capabilities []Capability `yaml:"capabilities,omitempty" json:"capabilities,omitempty"`
	RowTrust     `yaml:",inline" json:",inline"`
}

// On reports whether the row is enabled (the default).
func (r Row) On() bool { return r.Enabled == nil || *r.Enabled }

// Layer is one profile layer: a bundle, a project patch, a user patch.
type Layer struct {
	Name       string `yaml:"name,omitempty" json:"name,omitempty"`
	Extensions []Row  `yaml:"extensions" json:"extensions"`
}

// ParseLayer parses a YAML (or JSON) layer; unknown fields, rows without
// an id, duplicate ids and further YAML documents are errors. name defaults the layer's Name.
func ParseLayer(name string, data []byte) (Layer, error) {
	var l Layer
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&l); err != nil && !errors.Is(err, io.EOF) {
		return Layer{}, fmt.Errorf("ext: layer %q: %w", name, err)
	}
	var more yaml.Node
	if err := dec.Decode(&more); !errors.Is(err, io.EOF) {
		return Layer{}, fmt.Errorf("ext: layer %q: one YAML document per layer (use one layer per file)", name)
	}
	if l.Name == "" {
		l.Name = name
	}
	seen := map[string]bool{}
	for i, r := range l.Extensions {
		if r.ID == "" {
			return Layer{}, fmt.Errorf("ext: layer %q: row %d has no id", l.Name, i)
		}
		if seen[r.ID] {
			return Layer{}, fmt.Errorf("ext: layer %q: id %q twice", l.Name, r.ID)
		}
		seen[r.ID] = true
	}
	return l, nil
}

// ReadLayer reads a layer file (the layer is named after the file).
func ReadLayer(path string) (Layer, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Layer{}, err
	}
	return ParseLayer(filepath.Base(path), b)
}

// Compose applies layers in order. A row whose id is already present
// patches it: a non-empty Use replaces the factory, a set Enabled replaces
// the switch, a present Config replaces the whole config (no deep merge,
// so a patch always states the config it means). A new id appends a row,
// which must name its factory.
func Compose(layers ...Layer) ([]Row, error) {
	var rows []Row
	index := map[string]int{}
	for _, l := range layers {
		for _, r := range l.Extensions {
			i, ok := index[r.ID]
			if !ok {
				if r.Use == "" {
					return nil, fmt.Errorf("ext: layer %q: new row %q has no use", l.Name, r.ID)
				}
				index[r.ID] = len(rows)
				rows = append(rows, r)
				continue
			}
			if r.Use != "" {
				rows[i].Use = r.Use
			}
			if r.Enabled != nil {
				rows[i].Enabled = r.Enabled
			}
			if r.Config != nil {
				rows[i].Config = r.Config
			}
			if r.Capabilities != nil {
				rows[i].Capabilities = slices.Clone(r.Capabilities)
			}
			if r.KeyID != "" || r.Signature != "" {
				rows[i].RowTrust = r.RowTrust
			}
		}
	}
	return rows, nil
}

// Dump renders composed rows as a YAML layer (what a profile boots).
func Dump(rows []Row) ([]byte, error) {
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(Layer{Extensions: rows}); err != nil {
		return nil, err
	}
	return buf.Bytes(), enc.Close()
}

// Build instantiates the enabled rows through their factories; each
// extension is named by its row id.
func Build(rows []Row) ([]Extension, error) {
	var exts []Extension
	for _, r := range rows {
		if !r.On() {
			continue
		}
		f, ok := factories.Load(r.Use)
		if !ok {
			return nil, fmt.Errorf("%w factory %q (row %q)", ErrUnknown, r.Use, r.ID)
		}
		e, err := f.(Factory)(r.Config)
		if err != nil {
			return nil, fmt.Errorf("ext: row %q (%s): %w", r.ID, r.Use, err)
		}
		exts = append(exts, named{Extension: e, id: r.ID})
	}
	return exts, nil
}

// Boot composes layers, builds the rows and loads them into a new Host.
func Boot(layers ...Layer) (*Host, error) {
	rows, err := Compose(layers...)
	if err != nil {
		return nil, err
	}
	exts, err := Build(rows)
	if err != nil {
		return nil, err
	}
	h := NewHost()
	if err := h.Load(exts...); err != nil {
		return nil, err
	}
	h.mu.Lock()
	h.profile = slices.Clone(rows)
	h.mu.Unlock()
	return h, nil
}

type named struct {
	Extension
	id string
}

func (n named) Name() string { return n.id }

func (n named) Requires() []string { return requiresOf(n.Extension) }

func (n named) Capabilities() []Capability {
	if c, ok := n.Extension.(Capabilitier); ok {
		return c.Capabilities()
	}
	return nil
}
