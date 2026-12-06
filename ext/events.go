package ext

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

// Domain classifies an event (DeepSeek Harness' three event domains).
type Domain string

const (
	// DomainSession events are durable facts appended to a thread's
	// session log; they survive a restart.
	DomainSession Domain = "session"
	// DomainAgent events observe or intercept an agent's work in flight.
	DomainAgent Domain = "agent"
	// DomainCapability events attach policy and adapters to a seam (tool
	// calls, file access, telemetry) without importing the agent loop.
	DomainCapability Domain = "capability"
)

// EventSpec describes an event type in a Host's catalog.
type EventSpec struct {
	// Name is namespaced: "tool/before", "acme.audit/flagged".
	Name   string `json:"name"`
	Domain Domain `json:"domain"`
	// Version of the payload shape (bump on incompatible changes).
	Version int `json:"version"`
	// Interceptable: handlers may modify the payload, and the first
	// handler error stops the dispatch and is returned (deny / block).
	// Other events are observe-only: every handler runs, errors are joined.
	Interceptable bool   `json:"interceptable,omitempty"`
	Doc           string `json:"doc,omitempty"`
	// Owner is the registering extension ("core" for built-ins).
	Owner string `json:"owner"`
	// Schema is the payload's JSON Schema, derived from its Go type
	// (empty for types tool.SchemaOf cannot express, e.g. recursive ones).
	Schema json.RawMessage `json:"schema,omitempty"`
}

// Event is a typed handle on a live (agent or capability) event type.
type Event[T any] struct{ name string }

// Name is the event's catalog name.
func (e Event[T]) Name() string { return e.name }

// Handler handles one event; v may be modified for interceptable events.
type Handler[T any] func(ctx context.Context, v *T) error

type handlerEntry struct {
	id    uint64
	owner string
	fn    func(context.Context, any) error
}

var eventName = regexp.MustCompile(`^[a-z][a-z0-9_]*([./][a-z][a-z0-9_]*)+$`)

// NewEvent declares a live event type owned by the registering extension.
// spec.Domain must be DomainAgent or DomainCapability (durable facts are
// SessionEvent); Owner and Schema are filled in.
func NewEvent[T any](r *Registry, spec EventSpec) (Event[T], error) {
	if spec.Domain != DomainAgent && spec.Domain != DomainCapability {
		return Event[T]{}, fmt.Errorf("%w: event %q: domain must be agent or capability", errBadExtension, spec.Name)
	}
	if err := r.addEvent(spec, schemaOf[T]()); err != nil {
		return Event[T]{}, err
	}
	return Event[T]{name: spec.Name}, nil
}

func (r *Registry) addEvent(spec EventSpec, sch json.RawMessage) error {
	if !eventName.MatchString(spec.Name) {
		return fmt.Errorf("%w: event name %q must be namespaced (\"myext/thing\")", errBadExtension, spec.Name)
	}
	if have, ok := r.h.events[spec.Name]; ok {
		return fmt.Errorf("%w: event %q (by %q)", ErrDuplicate, spec.Name, have.Owner)
	}
	if spec.Version == 0 {
		spec.Version = 1
	}
	spec.Owner, spec.Schema = r.Name(), sch
	r.h.events[spec.Name] = spec
	r.OnDispose(func() {
		delete(r.h.events, spec.Name)
		delete(r.h.handlers, spec.Name)
	})
	return nil
}

// schemaOf derives T's JSON Schema with tool.SchemaOf's rules; types it
// cannot express (recursive, non-struct) have none.
func schemaOf[T any]() (s json.RawMessage) {
	defer func() {
		if recover() != nil {
			s = nil
		}
	}()
	var zero T
	return tool.SchemaOf(zero)
}

// sessionTypes keeps session entry types process-wide: a session log may
// hold them after their extension unloads, so the type stays registered
// and a reload of the same extension reuses it.
var sessionTypes sync.Map // name → sessionReg

type sessionReg struct {
	typ reflect.Type
	t   any
}

// SessionEvent declares a durable session event type: entries of this
// type can be appended to a thread's session log (log.Type.New) and
// are validated on Append. The catalog entry unloads with the extension;
// the session type itself stays registered for the process (logs keep
// such entries), and loading an extension again with the same name and
// Go type reuses it — a different Go type under that name is an error.
func SessionEvent[T any](r *Registry, name string, version int, validate func(T) error, doc string) (t log.Type[T], err error) {
	typ := reflect.TypeFor[T]()
	if v, ok := sessionTypes.Load(name); ok {
		reg := v.(sessionReg)
		if reg.typ != typ {
			return t, fmt.Errorf("%w: session event %q has type %v, not %v", ErrDuplicate, name, reg.typ, typ)
		}
		t = reg.t.(log.Type[T])
	} else {
		func() {
			defer func() {
				if p := recover(); p != nil {
					err = fmt.Errorf("%w: session event %q: %v", errBadExtension, name, p)
				}
			}()
			t = log.Register(name, validate)
		}()
		if err != nil {
			return t, err
		}
		sessionTypes.Store(name, sessionReg{typ: typ, t: t})
	}
	return t, r.addEvent(EventSpec{Name: name, Domain: DomainSession, Version: version, Doc: doc}, schemaOf[T]())
}

// Subscribe adds a handler for ev, run after the handlers registered
// before it (load order). The handler is removed when the extension
// unloads; agents already built see the change at the next event.
func Subscribe[T any](r *Registry, ev Event[T], fn Handler[T]) error {
	spec, ok := r.h.events[ev.name]
	if !ok {
		return fmt.Errorf("%w event %q", ErrUnknown, ev.name)
	}
	if spec.Domain == DomainSession {
		return fmt.Errorf("%w: session event %q has no live handlers (project the log)", errBadExtension, ev.name)
	}
	r.h.nextID++
	id := r.h.nextID
	r.h.handlers[ev.name] = append(r.h.handlers[ev.name], handlerEntry{id: id, owner: r.Name(),
		fn: func(ctx context.Context, v any) error { return fn(ctx, v.(*T)) }})
	r.OnDispose(func() {
		r.h.handlers[ev.name] = slices.DeleteFunc(r.h.handlers[ev.name], func(e handlerEntry) bool { return e.id == id })
	})
	return nil
}

// Dispatch runs ev's handlers on v. Interceptable events stop at the first
// error and return it; observe-only events run every handler and return
// the joined errors. Do not dispatch from inside Register (the Host is
// locked while loading).
func Dispatch[T any](ctx context.Context, h *Host, ev Event[T], v *T) error {
	h.mu.RLock()
	spec, ok := h.events[ev.name]
	hs := slices.Clone(h.handlers[ev.name])
	h.mu.RUnlock()
	if !ok {
		return fmt.Errorf("%w event %q", ErrUnknown, ev.name)
	}
	var errs []error
	for _, e := range hs {
		if err := e.fn(ctx, v); err != nil {
			if spec.Interceptable {
				return err
			}
			errs = append(errs, fmt.Errorf("%s: %w", e.owner, err))
		}
	}
	return errors.Join(errs...)
}

func (h *Host) hasHandlers(name string) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.handlers[name]) > 0
}

// Subscription is one live event handler registration in a Snapshot.
type Subscription struct {
	Event string `json:"event"`
	Owner string `json:"owner"`
	Order uint64 `json:"order"`
}

// Snapshot describes the Host's loaded extensions, event catalog and live
// subscriptions for diagnostics. Handler functions are intentionally not
// exposed.
type Snapshot struct {
	Version       uint64         `json:"version"`
	Loaded        []string       `json:"loaded"`
	Events        []EventSpec    `json:"events"`
	Subscriptions []Subscription `json:"subscriptions"`
	Profile       []Row          `json:"profile,omitempty"`
}

// Snapshot returns a consistent point-in-time diagnostic view of the Host.
func (h *Host) Snapshot() Snapshot {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := Snapshot{Version: h.version, Loaded: slices.Clone(h.order), Events: make([]EventSpec, 0, len(h.events)), Profile: slices.Clone(h.profile)}
	for _, s := range h.events {
		out.Events = append(out.Events, s)
	}
	sort.Slice(out.Events, func(i, j int) bool { return out.Events[i].Name < out.Events[j].Name })
	for name, hs := range h.handlers {
		for _, e := range hs {
			out.Subscriptions = append(out.Subscriptions, Subscription{Event: name, Owner: e.owner, Order: e.id})
		}
	}
	sort.Slice(out.Subscriptions, func(i, j int) bool {
		if out.Subscriptions[i].Event != out.Subscriptions[j].Event {
			return out.Subscriptions[i].Event < out.Subscriptions[j].Event
		}
		return out.Subscriptions[i].Order < out.Subscriptions[j].Order
	})
	return out
}

// Events returns the Host's event catalog sorted by name.
func (h *Host) Events() []EventSpec {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := make([]EventSpec, 0, len(h.events))
	for _, s := range h.events {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// ToolCallEvent is the payload of EventToolBefore: handlers may rewrite
// Input (re-validated by the tool) or return an error to deny the call —
// the model then gets an error result carrying the reason.
type ToolCallEvent struct {
	Thread string          `json:"thread"`
	ID     string          `json:"id"`
	Name   string          `json:"name"`
	Input  json.RawMessage `json:"input"`
}

// ToolResultEvent is the payload of EventToolAfter (observe-only); a call
// denied at EventToolBefore is reported too, with Denied set.
type ToolResultEvent struct {
	Thread   string          `json:"thread"`
	ID       string          `json:"id"`
	Name     string          `json:"name"`
	Input    json.RawMessage `json:"input"`
	Result   tool.Result     `json:"result"`
	Err      string          `json:"err,omitempty"`
	Denied   bool            `json:"denied,omitempty"`
	Duration time.Duration   `json:"duration"`
}

// ModelCallEvent is the payload of EventModelBefore: handlers may rewrite
// System and remove names from Tools (tools withheld from this request);
// an error fails the model call.
type ModelCallEvent struct {
	Thread   string   `json:"thread"`
	System   string   `json:"system"`
	Messages int      `json:"messages"`
	Tools    []string `json:"tools"`
}

// CompactionEvent is the payload of EventCompactionSummarize. Handlers may
// rewrite Messages or Prompt before the default summarizer sees them, or
// replace compaction by setting Handled and Summary. Replacing compaction is
// a durable model-step input: implementations must be deterministic and any
// auxiliary model usage they report is recorded by deep.
type CompactionEvent struct {
	Thread   string           `json:"thread"`
	Prompt   string           `json:"prompt"`
	Messages []schema.Message `json:"messages"`
	Summary  string           `json:"summary,omitempty"`
	Handled  bool             `json:"handled,omitempty"`
	Provider string           `json:"provider,omitempty"`
	Model    string           `json:"model,omitempty"`
	Usage    *schema.Usage    `json:"usage,omitempty"`
}

// ModelReplyEvent is the payload of EventModelAfter (observe-only).
type ModelReplyEvent struct {
	Thread   string          `json:"thread"`
	Message  *schema.Message `json:"message,omitempty"`
	Err      string          `json:"err,omitempty"`
	Duration time.Duration   `json:"duration"`
}

// Built-in events dispatched by every agent built from a Host.
var (
	EventToolBefore          = Event[ToolCallEvent]{name: "tool/before"}
	EventToolAfter           = Event[ToolResultEvent]{name: "tool/after"}
	EventModelBefore         = Event[ModelCallEvent]{name: "model/before"}
	EventModelAfter          = Event[ModelReplyEvent]{name: "model/after"}
	EventCompactionSummarize = Event[CompactionEvent]{name: "compaction/summarize"}
)

var builtinEvents = []EventSpec{
	{Name: EventToolBefore.name, Domain: DomainCapability, Version: 1, Interceptable: true, Owner: "core",
		Doc: "before a tool call runs: rewrite the input or deny the call", Schema: schemaOf[ToolCallEvent]()},
	{Name: EventToolAfter.name, Domain: DomainCapability, Version: 1, Owner: "core",
		Doc: "after a tool call finished", Schema: schemaOf[ToolResultEvent]()},
	{Name: EventModelBefore.name, Domain: DomainAgent, Version: 1, Interceptable: true, Owner: "core",
		Doc: "before a model call: rewrite the system prompt, withhold tools, or fail the call", Schema: schemaOf[ModelCallEvent]()},
	{Name: EventModelAfter.name, Domain: DomainAgent, Version: 1, Owner: "core",
		Doc: "after a model call returned", Schema: schemaOf[ModelReplyEvent]()},
	{Name: EventCompactionSummarize.name, Domain: DomainAgent, Version: 1, Interceptable: true, Owner: "core",
		Doc: "before durable conversation compaction: rewrite the summarizer input or replace the summary", Schema: schemaOf[CompactionEvent]()},
}
