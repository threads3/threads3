// Package a2ui carries A2UI v1.0 (https://a2ui.org, agent-to-UI): an
// agent describes interactive UI as JSON messages (createSurface,
// updateComponents, updateDataModel, deleteSurface) over the Basic
// Catalog; a renderer draws them and sends user actions back.
//
// The agent side here: Validate checks messages against the official
// v1.0 schemas (embedded from a2ui-project/a2ui, Apache-2.0) plus the
// structural rules a schema cannot express (unique ids, existing child
// references, a root on new surfaces, safe media URLs); Tool is the
// `render_ui` tool an agent calls with the messages; Surfaces collects
// what a transcript rendered (for channels like A2A); ActionText turns a
// renderer `action` into the user message that continues the
// conversation, ParseAction reads it back.
package a2ui

import (
	"bytes"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// Protocol constants.
const (
	Version        = "1.0"
	BasicCatalogID = "https://a2ui.org/specification/v1_0/catalogs/basic/catalog.json"
	// ExtensionURI is the A2A extension (agent card capability, request
	// activation).
	ExtensionURI = "https://a2ui.org/a2a-extension/a2ui/v1.0"
	// MIMEType marks an A2A DataPart holding a list of A2UI messages.
	MIMEType = "application/a2ui+json"
	// ToolName is the tool agents render UI with.
	ToolName = "render_ui"
)

//go:embed schemas/*.json
var schemaFS embed.FS

const schemaBase = "https://a2ui.org/specification/v1_0/"

// rre2 rewrites the UAX #31 identifier classes Go's RE2 lacks into the
// categories they stand for.
func rre2(raw []byte) []byte {
	raw = bytes.ReplaceAll(raw, []byte(`\\p{XID_Start}`), []byte(xidStart))
	return bytes.ReplaceAll(raw, []byte(`\\p{XID_Continue}`), []byte(xidContinue))
}

// compile builds the envelope schemas with catalog (nil = the Basic
// Catalog) as the "catalog.json" the envelope references.
func compile(catalog []byte) (toRenderer, toAgent *jsonschema.Schema, err error) {
	c := jsonschema.NewCompiler()
	add := func(raw []byte, url string) {
		if err != nil {
			return
		}
		var doc any
		if doc, err = jsonschema.UnmarshalJSON(bytes.NewReader(rre2(raw))); err == nil {
			err = c.AddResource(url, doc)
		}
	}
	file := func(name string) []byte {
		raw, e := schemaFS.ReadFile("schemas/" + name)
		if e != nil && err == nil {
			err = e
		}
		return raw
	}
	common := file("common_types.json")
	add(common, schemaBase+"common_types.json")
	if catalog == nil {
		basic := file("basic_catalog.json")
		// the catalog's relative refs resolve next to its own $id
		add(common, schemaBase+"catalogs/basic/common_types.json")
		add(basic, schemaBase+"catalogs/basic/catalog.json")
		// the envelope references its catalog as "catalog.json": the basic one
		add(basic, schemaBase+"catalog.json")
	} else {
		add(catalog, schemaBase+"catalog.json")
	}
	add(file("agent_to_renderer.json"), schemaBase+"agent_to_renderer.json")
	add(file("renderer_to_agent.json"), schemaBase+"renderer_to_agent.json")
	if err != nil {
		return nil, nil, err
	}
	if toRenderer, err = c.Compile(schemaBase + "agent_to_renderer.json"); err != nil {
		return nil, nil, err
	}
	toAgent, err = c.Compile(schemaBase + "renderer_to_agent.json")
	return toRenderer, toAgent, err
}

var (
	basicOnce sync.Once
	basic     *Validator
	errBasic  error
)

// Basic is the validator of the Basic Catalog with the default limits.
func Basic() (*Validator, error) {
	basicOnce.Do(func() { basic, errBasic = NewValidator(ValidatorOptions{}) })
	return basic, errBasic
}

func schemas() (*jsonschema.Schema, *jsonschema.Schema, error) {
	v, err := Basic()
	if err != nil {
		return nil, nil, err
	}
	return v.toRenderer, v.toAgent, nil
}

// Catalog is an A2UI component catalog (the A2UI catalog document:
// catalogId, components, functions, $defs.anyComponent / anyFunction).
type Catalog struct {
	// Schema is the catalog document.
	Schema json.RawMessage
	// Prompt describes the components to the model (render_ui's catalog
	// section); "" lists the catalog's component names and instructions.
	Prompt string
}

// Limits bound one render_ui call; zero fields take DefaultLimits.
type Limits struct {
	Messages, Components, Bytes int
}

// DefaultLimits are the limits of a call when none are configured.
var DefaultLimits = Limits{Messages: MaxMessages, Components: MaxComponents, Bytes: MaxBytes}

func (l Limits) orDefault() Limits {
	if l.Messages <= 0 {
		l.Messages = DefaultLimits.Messages
	}
	if l.Components <= 0 {
		l.Components = DefaultLimits.Components
	}
	if l.Bytes <= 0 {
		l.Bytes = DefaultLimits.Bytes
	}
	return l
}

// ValidatorOptions configure NewValidator.
type ValidatorOptions struct {
	// Catalog replaces the Basic Catalog (nil = Basic).
	Catalog *Catalog
	Limits  Limits
	// URLAllowed decides media URLs (url / posterUrl); nil = SafeURL.
	URLAllowed func(string) bool
}

// Validator checks agent-to-renderer messages against one catalog.
type Validator struct {
	catalogID           string
	prompt              string
	toRenderer, toAgent *jsonschema.Schema
	limits              Limits
	urlOK               func(string) bool
}

// NewValidator compiles the v1.0 envelope schemas over the options'
// catalog.
func NewValidator(o ValidatorOptions) (*Validator, error) {
	v := &Validator{catalogID: BasicCatalogID, prompt: basicComponents, limits: o.Limits.orDefault(), urlOK: o.URLAllowed}
	if v.urlOK == nil {
		v.urlOK = SafeURL
	}
	var catalog []byte
	if o.Catalog != nil {
		var doc struct {
			CatalogID    string                     `json:"catalogId"`
			Instructions string                     `json:"instructions"`
			Components   map[string]json.RawMessage `json:"components"`
			Defs         map[string]json.RawMessage `json:"$defs"`
		}
		if err := json.Unmarshal(o.Catalog.Schema, &doc); err != nil {
			return nil, fmt.Errorf("a2ui catalog: %w", err)
		}
		if doc.CatalogID == "" || len(doc.Defs["anyComponent"]) == 0 {
			return nil, errors.New("a2ui catalog: needs a catalogId and $defs.anyComponent")
		}
		// resolve the catalog's relative refs next to the envelope (the
		// common types live there), whatever its own $id says
		var raw map[string]json.RawMessage
		_ = json.Unmarshal(o.Catalog.Schema, &raw)
		delete(raw, "$id")
		if len(doc.Defs["anyFunction"]) == 0 { // the common types reference it: no functions
			doc.Defs["anyFunction"] = json.RawMessage(`false`)
			raw["$defs"], _ = json.Marshal(doc.Defs)
		}
		catalog, _ = json.Marshal(raw)
		v.catalogID = doc.CatalogID
		if v.prompt = o.Catalog.Prompt; v.prompt == "" {
			names := make([]string, 0, len(doc.Components))
			for n := range doc.Components {
				names = append(names, n)
			}
			slices.Sort(names)
			v.prompt = "Components (catalog " + doc.CatalogID + "): " + strings.Join(names, ", ") + "."
			if ins := strings.TrimSpace(doc.Instructions); ins != "" && len(ins) <= 4000 {
				v.prompt += "\n" + ins
			}
		}
	}
	var err error
	if v.toRenderer, v.toAgent, err = compile(catalog); err != nil {
		return nil, fmt.Errorf("a2ui schemas: %w", err)
	}
	return v, nil
}

// CatalogID is the catalog surfaces must use.
func (v *Validator) CatalogID() string { return v.catalogID }

// Limits are the call limits in effect.
func (v *Validator) Limits() Limits { return v.limits }

// UAX #31 XID_Start / XID_Continue approximated by their general
// categories (JSON-escaped for the schemas).
const (
	xidStart    = `\\p{L}\\p{Nl}`
	xidContinue = `\\p{L}\\p{Nl}\\p{Mn}\\p{Mc}\\p{Nd}\\p{Pc}`
)

// idRe is the UAX #31 identifier rule for component ids.
var idRe = regexp.MustCompile(`^[\p{L}\p{Nl}_][\p{L}\p{Nl}\p{Mn}\p{Mc}\p{Nd}\p{Pc}]*$`)

// Limits of one render_ui call.
const (
	MaxMessages   = 50
	MaxComponents = 500
	MaxBytes      = 256 << 10
)

// component is the structural part of a component object.
type component struct {
	ID        string          `json:"id"`
	Component string          `json:"component"`
	Child     json.RawMessage `json:"child"`
	Children  json.RawMessage `json:"children"`
	Trigger   json.RawMessage `json:"trigger"`
	Content   json.RawMessage `json:"content"`
	Tabs      []struct {
		Child json.RawMessage `json:"child"`
	} `json:"tabs"`
	URL       json.RawMessage `json:"url"`
	PosterURL json.RawMessage `json:"posterUrl"`
}

type envelope struct {
	Version       string `json:"version"`
	CreateSurface *struct {
		SurfaceID  string            `json:"surfaceId"`
		CatalogID  string            `json:"catalogId"`
		Components []json.RawMessage `json:"components"`
	} `json:"createSurface"`
	UpdateComponents *struct {
		SurfaceID  string            `json:"surfaceId"`
		Components []json.RawMessage `json:"components"`
	} `json:"updateComponents"`
	UpdateDataModel *struct {
		SurfaceID string `json:"surfaceId"`
	} `json:"updateDataModel"`
	DeleteSurface *struct {
		SurfaceID string `json:"surfaceId"`
	} `json:"deleteSurface"`
}

// Validate checks a batch of agent-to-renderer messages with the Basic
// Catalog and the default limits (Basic().Validate).
func Validate(msgs []json.RawMessage) error {
	v, err := Basic()
	if err != nil {
		return err
	}
	return v.Validate(msgs)
}

// Validate checks a batch of agent-to-renderer messages: each against the
// v1.0 envelope schema with the validator's catalog, then across the
// batch — component ids unique per surface and UAX #31, child references
// present (in the batch; surfaces created earlier are not known here, so
// updates to them may reference components sent before), a "root"
// component in a surface created with components, only the validator's
// catalog, media URLs allowed (SafeURL by default). The error lists every
// problem (the model fixes them in one retry).
func (v *Validator) Validate(msgs []json.RawMessage) error {
	schema := v.toRenderer
	if len(msgs) == 0 {
		return errors.New("no messages")
	}
	if len(msgs) > v.limits.Messages {
		return fmt.Errorf("at most %d messages per call", v.limits.Messages)
	}
	var problems []string
	bad := func(i int, format string, a ...any) {
		problems = append(problems, fmt.Sprintf("messages[%d]: ", i)+fmt.Sprintf(format, a...))
	}
	size, count := 0, 0
	created := map[string]bool{}
	for i, raw := range msgs {
		size += len(raw)
		doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
		if err != nil {
			bad(i, "not JSON: %v", err)
			continue
		}
		if err := schema.Validate(doc); err != nil {
			bad(i, "%s", schemaError(err))
			continue
		}
		var env envelope
		_ = json.Unmarshal(raw, &env)
		var surface string
		var comps []json.RawMessage
		switch {
		case env.CreateSurface != nil:
			surface, comps = env.CreateSurface.SurfaceID, env.CreateSurface.Components
			if c := env.CreateSurface.CatalogID; c != "" && c != v.catalogID {
				bad(i, "catalogId must be %s (the only catalog this renderer has)", v.catalogID)
			}
			created[surface] = true
		case env.UpdateComponents != nil:
			surface, comps = env.UpdateComponents.SurfaceID, env.UpdateComponents.Components
		}
		if strings.TrimSpace(surface) == "" && (env.CreateSurface != nil || env.UpdateComponents != nil) {
			bad(i, "surfaceId is empty")
		}
		count += len(comps)
		problems = append(problems, v.checkComponents(i, comps, env.CreateSurface != nil)...)
	}
	if size > v.limits.Bytes {
		problems = append(problems, fmt.Sprintf("the messages are %d bytes, at most %d", size, v.limits.Bytes))
	}
	if count > v.limits.Components {
		problems = append(problems, fmt.Sprintf("%d components, at most %d", count, v.limits.Components))
	}
	if len(problems) > 0 {
		return errors.New(strings.Join(problems, "\n"))
	}
	return nil
}

// checkComponents applies the rules the schema cannot express to one
// message's components.
func (v *Validator) checkComponents(i int, comps []json.RawMessage, create bool) []string {
	var problems []string
	bad := func(format string, a ...any) {
		problems = append(problems, fmt.Sprintf("messages[%d]: ", i)+fmt.Sprintf(format, a...))
	}
	byID := map[string]component{}
	for j, raw := range comps {
		var c component
		_ = json.Unmarshal(raw, &c)
		switch {
		case !idRe.MatchString(c.ID):
			bad("components[%d]: id %q must be an identifier (letters, digits, _; not starting with a digit)", j, c.ID)
		case byID[c.ID].ID != "":
			bad("components[%d]: id %q is used twice", j, c.ID)
		}
		byID[c.ID] = c
		for _, u := range []json.RawMessage{c.URL, c.PosterURL} {
			var s string
			if json.Unmarshal(u, &s) == nil && !v.urlOK(s) {
				bad("component %q: url %q is not allowed (http(s), data: or a relative path)", c.ID, clip(s))
			}
		}
	}
	if create && len(comps) > 0 && byID["root"].ID == "" {
		bad("a surface needs a component with id \"root\"")
	}
	for _, c := range byID {
		for _, ref := range childRefs(c) {
			if byID[ref].ID == "" && create {
				bad("component %q references %q, which is not defined", c.ID, ref)
			}
		}
	}
	return problems
}

// childRefs are the component ids c references.
func childRefs(c component) []string {
	var out []string
	one := func(raw json.RawMessage) {
		var s string
		if json.Unmarshal(raw, &s) == nil && s != "" {
			out = append(out, s)
		}
	}
	one(c.Child)
	one(c.Trigger)
	one(c.Content)
	for _, t := range c.Tabs {
		one(t.Child)
	}
	var ids []string
	if json.Unmarshal(c.Children, &ids) == nil {
		out = append(out, ids...)
	}
	var tmpl struct {
		ComponentID string `json:"componentId"`
	}
	if json.Unmarshal(c.Children, &tmpl) == nil && tmpl.ComponentID != "" {
		out = append(out, tmpl.ComponentID)
	}
	return out
}

// SafeURL applies the Basic Catalog's media URL rules: trimmed, not
// empty, http(s) with "//" and a host, data:, or a relative path that
// does not start with two slashes (tabs and newlines dropped first).
func SafeURL(u string) bool {
	u = strings.TrimFunc(u, func(r rune) bool { return r <= ' ' })
	if u == "" {
		return false
	}
	head := u[:min(len(u), 64)]
	if strings.ContainsAny(head, "\t\n\r") {
		return false // browsers drop them: a disguised scheme or host
	}
	lower := strings.ToLower(head)
	switch {
	case strings.HasPrefix(lower, "https://"), strings.HasPrefix(lower, "http://"):
		rest := head[strings.Index(head, "//")+2:]
		return rest != "" && rest[0] != '/' && rest[0] != '\\'
	case strings.HasPrefix(lower, "data:"):
		return true
	}
	if i := strings.IndexAny(head, ":/?#\\"); i >= 0 && head[i] == ':' {
		return false // another scheme
	}
	norm := strings.ReplaceAll(head, `\`, "/")
	return !strings.HasPrefix(norm, "//")
}

func clip(s string) string {
	if len(s) > 60 {
		return s[:60] + "…"
	}
	return s
}

// schemaError is the schema's verdict, compact enough for the model.
func schemaError(err error) string {
	var ve *jsonschema.ValidationError
	if !errors.As(err, &ve) {
		return err.Error()
	}
	var leaves []string
	var walk func(e *jsonschema.ValidationError)
	walk = func(e *jsonschema.ValidationError) {
		if len(e.Causes) == 0 {
			msg, _, _ := strings.Cut(e.Error(), "\n")
			msg = strings.TrimPrefix(msg, "jsonschema validation failed with ")
			leaves = append(leaves, fmt.Sprintf("at /%s: %s", strings.Join(e.InstanceLocation, "/"), msg))
			return
		}
		for _, c := range e.Causes {
			walk(c)
		}
	}
	walk(ve)
	if len(leaves) > 8 {
		leaves = append(leaves[:8], fmt.Sprintf("… %d more", len(leaves)-8))
	}
	return "does not match the A2UI v1.0 schema: " + strings.Join(leaves, "; ")
}

func jsonschemaUnmarshal(raw json.RawMessage) (any, error) {
	return jsonschema.UnmarshalJSON(bytes.NewReader(raw))
}
