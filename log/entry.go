// Package log is an append-only, typed event log for agent threads: the
// single source of truth from which the model context, durable execution
// state, and every other view are derived by pure projections (the design
// of Pi's session trees and DeepSeek Harness's session log).
//
// A thread is a tree of immutable entries: every entry names its parent,
// the current leaf selects the active branch, and branching is appending
// a child to an earlier entry — nothing is ever rewritten. Edits to the
// history are entries too: a compaction replaces older entries in the
// model context with a summary, a context edit hides or replaces one
// entry on its branch, and the original entries stay in the log.
//
// Entries are validated when they are appended: an unknown type or data
// that does not decode as its registered Go type is refused at the
// source, never discovered when the log is read back. Extensions declare
// their own entry types with Register (namespaced names, e.g.
// "todo.plan").
//
// Stores persist thread logs behind single-writer Handles (Append, Flush as
// the one durability barrier); NewMemory and NewJSONL are the built-in
// stores and package logtest is the contract every store must pass.
// BuildView derives the model-visible context of a branch.
package log

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sync"
	"time"

	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// Entry is one immutable record of a thread log. Stores assign ID (when
// empty), Parent (the handle's leaf), Seq (the entry's offset in the log,
// from 0) and Time (when zero) on Append. Data is the JSON encoding of the
// entry type's Go value; callers must not modify it.
type Entry struct {
	ID     string `json:"id"`
	Parent string `json:"parent,omitempty"`
	// PrevHash is the hex SHA-256 hash of the parent entry, forming a
	// tamper-evident branch chain. It is empty for roots and for entries
	// written before audit chaining existed; stores fill it on Append.
	PrevHash string          `json:"prev_hash,omitempty"`
	Seq      int64           `json:"seq"`
	Time     time.Time       `json:"time"`
	Type     string          `json:"type"`
	Data     json.RawMessage `json:"data"`
}

// Type is a registered entry type whose data is a T.
type Type[T any] struct{ name string }

// Name is the type's name (Entry.Type).
func (t Type[T]) Name() string { return t.name }

// Is reports whether e is of this type.
func (t Type[T]) Is(e Entry) bool { return e.Type == t.name }

// New is an entry of this type carrying v (to be appended).
func (t Type[T]) New(v T) (Entry, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return Entry{}, fmt.Errorf("%w: %s: %v", ErrInvalid, t.name, err)
	}
	return Entry{Type: t.name, Data: raw}, nil
}

// MustNew is New for values that always encode (it panics otherwise).
func (t Type[T]) MustNew(v T) Entry {
	e, err := t.New(v)
	if err != nil {
		panic(err)
	}
	return e
}

// Decode returns e's data; e must be of this type.
func (t Type[T]) Decode(e Entry) (T, error) {
	var v T
	if e.Type != t.name {
		return v, fmt.Errorf("%w: entry %s is %q, not %q", ErrInvalid, e.ID, e.Type, t.name)
	}
	if err := json.Unmarshal(e.Data, &v); err != nil {
		return v, fmt.Errorf("%w: entry %s (%s): %v", ErrInvalid, e.ID, t.name, err)
	}
	return v, nil
}

type entryType struct {
	validate func(json.RawMessage) error
}

var (
	registry      sync.Map // name → entryType
	extName       = regexp.MustCompile(`^[a-z][a-z0-9_]*([./][a-z][a-z0-9_]*)+$`)
	validIDRe     = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	validThreadRe = regexp.MustCompile(`^[A-Za-z0-9_-]+(/[A-Za-z0-9_-]+){0,15}$`)
	errNoValue    = errors.New("no value")
)

// Register declares an extension entry type: name must be namespaced
// ("todo.plan", "acme/approval"; lowercase letters, digits and '_'
// separated by '.' or '/') so it never collides with the built-in types,
// and is registered once per process (a duplicate panics — call it from a
// package-level var). validate (optional) rejects values the type does
// not accept; data that does not decode as T is always rejected.
func Register[T any](name string, validate func(T) error) Type[T] {
	if !extName.MatchString(name) {
		panic(fmt.Sprintf("log: entry type %q must be namespaced (e.g. \"myext.state\")", name))
	}
	return register(name, validate)
}

func register[T any](name string, validate func(T) error) Type[T] {
	et := entryType{validate: func(raw json.RawMessage) error {
		if len(bytes.TrimSpace(raw)) == 0 {
			return errNoValue
		}
		var v T
		if err := json.Unmarshal(raw, &v); err != nil {
			return err
		}
		if validate != nil {
			return validate(v)
		}
		return nil
	}}
	if _, dup := registry.LoadOrStore(name, et); dup {
		panic(fmt.Sprintf("log: entry type %q registered twice", name))
	}
	return Type[T]{name: name}
}

// validate checks e's type and data (not its place in the log).
func validate(e Entry) error {
	v, ok := registry.Load(e.Type)
	if !ok {
		return fmt.Errorf("%w: %q", ErrUnknownType, e.Type)
	}
	if err := v.(entryType).validate(e.Data); err != nil {
		return fmt.Errorf("%w: %s entry: %v", ErrInvalid, e.Type, err)
	}
	return nil
}

// Built-in entry types.
var (
	// Message is a conversation message (user input, assistant reply, tool
	// results) on the model-visible surface.
	Message = register("message", func(m schema.Message) error {
		if m.Role != schema.RoleUser && m.Role != schema.RoleAssistant {
			return fmt.Errorf("role %q", m.Role)
		}
		return nil
	})
	// Injected is a message a host or extension adds to the model context
	// (instructions, notices, skill text); Source names its producer.
	Injected = register("injected", func(i InjectedMessage) error {
		if i.Source == "" {
			return errors.New("no source")
		}
		if i.Message.Role != schema.RoleUser && i.Message.Role != schema.RoleAssistant {
			return fmt.Errorf("role %q", i.Message.Role)
		}
		return nil
	})
	// System patches the system prompt sections and the tool loadout;
	// replaying a branch's patches yields the prompt and tools of its next
	// request.
	System = register("system", func(p SystemPatch) error {
		for _, s := range p.Sections {
			if s.Name == "" {
				return errors.New("section without a name")
			}
		}
		for _, t := range p.ToolsAdded {
			if t.Name == "" {
				return errors.New("tool without a name")
			}
		}
		return nil
	})
	// Model records the model (and settings) selected for later requests.
	Model = register("model", func(m ModelChange) error {
		if m.Model == "" {
			return errors.New("no model")
		}
		return nil
	})
	// Compaction replaces the entries before FirstKept (all earlier ones
	// when empty) with Summary in later model contexts.
	Compaction = register[CompactionData]("compaction", nil)
	// ContextEdit hides (Omit) or replaces (Content) one earlier entry in
	// the model context of its branch; the target stays in the log.
	ContextEdit = register("context_edit", func(c ContextEditData) error {
		if c.Target == "" {
			return errors.New("no target")
		}
		if c.Omit == (len(c.Content) > 0) {
			return errors.New("exactly one of omit and content")
		}
		return nil
	})
	// BranchSummary carries context from an abandoned branch into the
	// branch it starts.
	BranchSummary = register("branch_summary", func(b BranchSummaryData) error {
		if b.Summary == "" {
			return errors.New("no summary")
		}
		return nil
	})
	// Label bookmarks an entry ("" clears it).
	Label = register("label", func(l LabelData) error {
		if l.Target == "" {
			return errors.New("no target")
		}
		return nil
	})
	// TurnStart opens a turn (one user input and the work it causes).
	TurnStart = register[TurnStartData]("turn_start", nil)
	// TurnEnd closes the turn opened by entry Start.
	TurnEnd = register("turn_end", func(t TurnEndData) error {
		if t.Start == "" {
			return errors.New("no start")
		}
		return nil
	})
	// ToolDispatch records that a tool call is about to run (write it and
	// Flush before a side effect): a dispatch without a result after a
	// crash is a call whose outcome is unknown.
	ToolDispatch = register("tool_dispatch", func(d ToolDispatchData) error {
		if d.CallID == "" || d.Name == "" {
			return errors.New("call id and name are required")
		}
		return nil
	})
	// Usage is model usage outside any message (summaries, cache warming).
	Usage = register[UsageData]("usage", nil)

	// Step records the completed result (or typed error) of one durable
	// step. Key is the deterministic step key ("scope/name#ordinal").
	Step = register("step", func(s StepData) error {
		if s.Key == "" {
			return errors.New("no key")
		}
		if len(s.Result) == 0 == (s.Error == nil) {
			return errors.New("exactly one of result and error")
		}
		return nil
	})
	// Await records that execution is paused for external input under Key.
	Await = register("await", func(a AwaitData) error {
		if a.Key == "" {
			return errors.New("no key")
		}
		return nil
	})
	// Resume answers the Await entry of Key. A key can be answered once on
	// a branch; the reference is checked on Append.
	Resume = register("resume", func(r ResumeData) error {
		if r.Key == "" {
			return errors.New("no key")
		}
		if len(r.Value) == 0 {
			return errors.New("no value")
		}
		return nil
	})
	// Effect records the start and finish of a non-idempotent side effect.
	// A started effect without a finish after a crash has an unknown outcome.
	Effect = register("effect", func(e EffectData) error {
		if e.Key == "" {
			return errors.New("no key")
		}
		switch e.Phase {
		case EffectPhaseStarted:
			if len(e.Result) != 0 || e.Error != nil {
				return errors.New("a started effect has no result or error")
			}
		case EffectPhaseFinished:
			if len(e.Result) == 0 == (e.Error == nil) {
				return errors.New("exactly one of result and error")
			}
		default:
			return fmt.Errorf("phase %q", e.Phase)
		}
		return nil
	})
	// Reconcile is the human verdict on an effect whose outcome is unknown.
	// It must refer to a started effect without a finish on its branch.
	Reconcile = register("reconcile", func(r ReconcileData) error {
		if r.Key == "" {
			return errors.New("no key")
		}
		switch r.Verdict {
		case ReconcileApplied, ReconcileRerun:
			return nil
		default:
			return fmt.Errorf("verdict %q", r.Verdict)
		}
	})
	// Go records that a durable concurrent scope Key was declared.
	Go = register("go", func(g GoData) error {
		if g.Key == "" {
			return errors.New("no key")
		}
		return nil
	})
	// Child records that the durable step Key started the child thread
	// Thread; the step's result is still a Step entry.
	Child = register("child", func(c ChildData) error {
		if c.Key == "" || c.Thread == "" {
			return errors.New("key and thread are required")
		}
		return nil
	})
	// Version records the version chosen for a durable code change.
	VersionChange = register("version", func(v VersionData) error {
		if v.ChangeID == "" {
			return errors.New("no change id")
		}
		if v.Min > v.Max || v.Version < v.Min || v.Version > v.Max {
			return fmt.Errorf("version %d outside [%d, %d]", v.Version, v.Min, v.Max)
		}
		return nil
	})
	// Snapshot is a durable execution recovery snapshot written in the same
	// batch as the commit it follows.
	Snapshot = register("snapshot", func(s SnapshotData) error {
		state := bytes.TrimSpace(s.State)
		if s.Commit < 0 {
			return fmt.Errorf("commit %d", s.Commit)
		}
		if len(state) == 0 || state[0] != '{' {
			return errors.New("state must be a JSON object")
		}
		return nil
	})
)

// InjectedMessage is the data of an Injected entry.
type InjectedMessage struct {
	Source  string         `json:"source"`
	Message schema.Message `json:"message"`
}

// Section is one named part of the system prompt.
type Section struct {
	Name string `json:"name"`
	Text string `json:"text"`
}

// SectionPatch sets (Text) or removes (Text nil) a section.
type SectionPatch struct {
	Name string  `json:"name"`
	Text *string `json:"text"`
}

// SystemPatch is the data of a System entry: Reset starts from an empty
// prompt and loadout, then Sections are applied in order (a new section
// goes last) and tools are removed, then added (an added tool replaces
// one of the same name).
type SystemPatch struct {
	Reset        bool            `json:"reset,omitempty"`
	Sections     []SectionPatch  `json:"sections,omitempty"`
	ToolsRemoved []string        `json:"tools_removed,omitempty"`
	ToolsAdded   []model.ToolDef `json:"tools_added,omitempty"`
}

// SystemState is the system prompt and tool loadout a branch arrives at.
type SystemState struct {
	Sections []Section       `json:"sections,omitempty"`
	Tools    []model.ToolDef `json:"tools,omitempty"`
}

// ModelChange is the data of a Model entry. Settings are the request
// settings (sampling, limits, thinking) as the host encodes them.
type ModelChange struct {
	Model    string          `json:"model"`
	Settings json.RawMessage `json:"settings,omitempty"`
}

// CompactionData is the data of a Compaction entry. System, when set, is
// the complete prompt and loadout at the compaction (patches before it
// are then not replayed).
type CompactionData struct {
	Summary      string        `json:"summary"`
	FirstKept    string        `json:"first_kept,omitempty"`
	System       *SystemState  `json:"system,omitempty"`
	TokensBefore int64         `json:"tokens_before,omitempty"`
	Usage        *schema.Usage `json:"usage,omitempty"`
	// Taint marks summaries derived from untrusted input. Empty means
	// trusted for logs written before taint propagation existed.
	Taint schema.Taint `json:"taint,omitempty"`
}

// ContextEditData is the data of a ContextEdit entry.
type ContextEditData struct {
	Target  string         `json:"target"`
	Omit    bool           `json:"omit,omitempty"`
	Content []schema.Block `json:"content,omitempty"`
}

// BranchSummaryData is the data of a BranchSummary entry: From is the
// leaf of the abandoned branch.
type BranchSummaryData struct {
	From    string        `json:"from,omitempty"`
	Summary string        `json:"summary"`
	Usage   *schema.Usage `json:"usage,omitempty"`
}

// LabelData is the data of a Label entry.
type LabelData struct {
	Target string `json:"target"`
	Label  string `json:"label,omitempty"`
}

// TurnStartData is the data of a TurnStart entry.
type TurnStartData struct {
	Input string `json:"input,omitempty"` // host id of the input that opened the turn
}

// Turn end reasons.
const (
	EndDone        = "done"
	EndPaused      = "paused" // waiting for an approval or an answer
	EndCancelled   = "cancelled"
	EndFailed      = "failed"
	EndInterrupted = "interrupted" // closed on recovery: the process stopped mid-turn
)

// TurnEndData is the data of a TurnEnd entry.
type TurnEndData struct {
	Start  string `json:"start"`
	Reason string `json:"reason,omitempty"`
	Error  string `json:"error,omitempty"`
}

// Tool effects (ToolDispatchData.Effect), as tool.Spec declares them.
const (
	EffectRead          = "read"
	EffectWrite         = "write"
	EffectExec          = "exec"
	EffectExternalWrite = "external_write"
)

// ToolDispatchData is the data of a ToolDispatch entry.
type ToolDispatchData struct {
	CallID     string `json:"call_id"`
	Name       string `json:"name"`
	Effect     string `json:"effect,omitempty"`
	Idempotent bool   `json:"idempotent,omitempty"`
}

// UsageData is the data of a Usage entry.
type UsageData struct {
	Kind     string       `json:"kind"`
	Provider string       `json:"provider,omitempty"`
	Model    string       `json:"model,omitempty"`
	Usage    schema.Usage `json:"usage"`
	// Thread names the thread whose model call originally consumed the usage.
	// It is empty for usage produced directly in the containing thread. Parent
	// threads set it when they atomically rollup delegated usage, so cost and
	// budget accounting can distinguish a copy from a locally generated record.
	Thread string `json:"thread,omitempty"`
	// CopiedFromThread and CopiedFromEntry identify the immediate source entry
	// when this usage was rolled up from a child thread. They form the durable
	// deduplication cursor for later scans of that same child: entry IDs are
	// branch-local, so the thread half of the pair is required as well. These
	// fields are empty for usage generated directly in the containing thread.
	CopiedFromThread string `json:"copied_from_thread,omitempty"`
	CopiedFromEntry  string `json:"copied_from_entry,omitempty"`
}

// ErrorData is the serializable form of a durable step or effect error.
// Type names the error kind (so durable execution can reconstruct typed
// errors), Message its human-readable text, and Data optional structured
// details.
type ErrorData struct {
	Type    string          `json:"type"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

// StepData is the data of a Step entry.
type StepData struct {
	Key    string          `json:"key"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *ErrorData      `json:"error,omitempty"`
}

// AwaitData is the data of an Await entry. Prompt is the JSON encoding of
// the value presented to whoever answers the wait.
type AwaitData struct {
	Key    string          `json:"key"`
	Prompt json.RawMessage `json:"prompt,omitempty"`
	Scope  string          `json:"scope,omitempty"`
}

// ResumeData is the data of a Resume entry.
type ResumeData struct {
	Key   string          `json:"key"`
	Value json.RawMessage `json:"value"`
}

// Effect phases.
type EffectPhase string

const (
	EffectPhaseStarted  EffectPhase = "started"
	EffectPhaseFinished EffectPhase = "finished"
)

// EffectData is the data of an Effect entry. Info describes the side
// effect for operators before it starts; a finished entry carries exactly
// one of Result and Error.
type EffectData struct {
	Key    string          `json:"key"`
	Phase  EffectPhase     `json:"phase"`
	Info   json.RawMessage `json:"info,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *ErrorData      `json:"error,omitempty"`
}

// Reconcile verdicts.
type ReconcileVerdict string

const (
	ReconcileApplied ReconcileVerdict = "applied"
	ReconcileRerun   ReconcileVerdict = "rerun"
)

// ReconcileData is the data of a Reconcile entry. Result optionally
// carries the outcome an applied effect is known to have produced.
type ReconcileData struct {
	Key     string           `json:"key"`
	Verdict ReconcileVerdict `json:"verdict"`
	Result  json.RawMessage  `json:"result,omitempty"`
	Note    string           `json:"note,omitempty"`
	// WriteID, when present, deduplicates one logical verdict write across
	// at-least-once delivery. It is deliberately separate from Key because a
	// rerun verdict may cause the same effect key to start a new outcome.
	WriteID string `json:"write_id,omitempty"`
	// EffectID, when present, is the exact started-effect entry whose unknown
	// outcome this verdict answers. It prevents a delayed queued verdict from
	// being applied to a newer attempt after an intervening rerun.
	EffectID string `json:"effect_id,omitempty"`
}

// GoData is the data of a Go entry.
type GoData struct {
	Key string `json:"key"`
}

// ChildData is the data of a Child entry.
type ChildData struct {
	Key    string `json:"key"`
	Thread string `json:"thread"`
}

// VersionData is the data of a version entry.
type VersionData struct {
	ChangeID string `json:"change_id"`
	Min      int    `json:"min"`
	Max      int    `json:"max"`
	Version  int    `json:"version"`
}

// SnapshotData is the data of a Snapshot entry. Commit counts the durable
// commits the snapshot covers; State is the execution's recovery state.
type SnapshotData struct {
	Commit int64           `json:"commit"`
	State  json.RawMessage `json:"state"`
}
