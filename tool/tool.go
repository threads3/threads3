// Package tool defines the tool contract: specs with input schemas, the
// Tool interface, a registry, and JSON-schema input validation.
package tool

import (
	"bytes"
	"context"
	"encoding/json"
	"regexp"
	"sort"
	"sync"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/netguard"
	"github.com/threads3/threads3/sandbox"
	"github.com/threads3/threads3/schema"
)

// Effect classifies the side-effect footprint of a tool for policy
// decisions.
type Effect string

const (
	EffectReadOnly       Effect = "read_only"
	EffectWorkspaceWrite Effect = "workspace_write"
	EffectExec           Effect = "exec"
	EffectExternalWrite  Effect = "external_write"
)

// ClassOutsideSandbox is the policy class of an exec call that asks to run
// without the exec sandbox (network access, writes outside the workspace).
// Policy rules unlock it only as "<tool>:outside_sandbox" (suggest and
// auto-edit ask, full-auto denies); the engine drops the sandbox for a call
// only when its Spec.Classify returns this class, i.e. after the policy (or
// the person asked) allowed exactly that.
const ClassOutsideSandbox = "outside_sandbox"

// EgressRule and EgressPolicy are the tool profile's outbound HTTP(S)
// allowlist declaration. The agent execution boundary enforces it for URL
// input, and netguard clients configured with the same policy enforce it per
// HTTP request.
type EgressRule = netguard.EgressRule
type EgressPolicy = netguard.EgressPolicy

// Spec describes a tool to the runtime and the model.
type Spec struct {
	Name        string `json:"name"`
	Version     string `json:"version"`
	Description string `json:"description"`
	// InputSchema is a JSON Schema the call input must satisfy.
	InputSchema json.RawMessage `json:"input_schema"`
	Effect      Effect          `json:"effect"`
	// Egress is the tool profile's outbound URL allowlist. nil means no
	// egress declaration (legacy unrestricted); a non-nil empty policy denies
	// all URLs found in call input.
	Egress *EgressPolicy `json:"egress,omitempty"`
	// BlockSensitiveURL blocks high-entropy or credential-looking URL input
	// once the branch is tainted. Hosts normally enable it through
	// security.Egress rather than setting individual tool specs.
	BlockSensitiveURL bool `json:"block_sensitive_url,omitempty"`
	// PreserveSecretTemplates leaves {{secret:name}} input unchanged at the
	// execution boundary. Delegation and prompt-construction tools use it
	// because their input is instructions for another agent, not credentials
	// consumed by the tool itself.
	PreserveSecretTemplates bool `json:"preserve_secret_templates,omitempty"`
	// Idempotent marks tools safe to retry under the same IdempotencyKey.
	Idempotent bool `json:"idempotent"`
	// Timeout bounds a single execution. Zero means the runtime default
	// (120s); NoTimeout means the tool manages its own bound (e.g.
	// `task` waits on a child run's budget).
	Timeout time.Duration `json:"timeout,omitempty"`
	// Classify maps a call's input to a policy class (empty = none).
	// Policy rules may then match "<tool>:<class>" specifically — a plain
	// tool-name allow does not unlock the class.
	Classify func(input json.RawMessage) string `json:"-"`
	// DeferLoading keeps the tool out of model requests until the model
	// finds it with tool_search (prebuilt.ToolSearch; LangChain's
	// defer_loading), however few tools there are.
	DeferLoading bool `json:"defer_loading,omitempty"`
}

// NoTimeout opts a tool out of the runtime's default execution bound.
// Use for tools that manage their own bound internally.
const NoTimeout = -1

// ProcessSpec describes a background process for ProcessStarter.
type ProcessSpec struct {
	// Command runs through `bash -c`.
	Command string
	// Workdir is the working directory.
	Workdir string
	// Env is the exact process environment when non-nil. Nil preserves the
	// starter's historical behavior of inheriting the parent environment.
	// Exec tools that expose model-controlled commands should pass an
	// explicitly scrubbed environment rather than relying on nil inheritance.
	Env []string
	// Sandbox confines the process when non-nil.
	Sandbox *sandbox.Spec
	// Timeout optionally bounds the background process lifetime. Zero means
	// no manager-imposed lifetime; callers use kill_process for open-ended
	// servers and watchers.
	Timeout time.Duration
	// IdempotencyKey deduplicates a retried start after an owner crash. It is
	// part of the specification because the tool runtime, not the process
	// manager, owns the durable call identity.
	IdempotencyKey string
}

// ProcessStarter launches detached background processes on behalf of
// exec tools (the runtime injects it into Call.Procs so tool packages
// stay engine-agnostic).
type ProcessStarter interface {
	// Start launches the process and returns its lease id and pid.
	Start(ctx context.Context, spec ProcessSpec) (id string, pid int, err error)
}

// StartWaiter is an optional ProcessStarter extension: AwaitStarted
// blocks briefly (the starter caps at its own bound) and reports whether
// the process is still alive, so a tool can fail fast on a command that
// dies at startup instead of lying about a live background job.
type StartWaiter interface {
	// AwaitStarted waits up to max for the lease to either still be
	// running (exited=false) or to have died (exited=true, with the exit
	// code and an output tail). Unknown ids return an error.
	AwaitStarted(ctx context.Context, id string, max time.Duration) (exited bool, code int, outputTail string, err error)
}

// Call is one tool invocation.
type Call struct {
	// Scope is the tenant partition the call's run belongs to; used by
	// tools that must authorize against scope-scoped state.
	Scope  string
	RunID  string
	TaskID string
	// Agent is the run's definition name (namespacing per-agent data).
	Agent string `json:"agent,omitempty"`
	// Principal is who the run acts for (namespacing per-user data; ""
	// on single-user hosts).
	Principal string `json:"principal,omitempty"`
	CallID    string
	AttemptID string
	// Sequence is the agent-runtime ordinal of this call within its input.
	// It distinguishes reused provider call ids across turns.
	Sequence int `json:"-"`
	// IdempotencyKey is stable for one durable call across crash retries and
	// distinct when a provider reuses the same call id in a later turn.
	IdempotencyKey string
	Input          json.RawMessage
	// Workdir is the normalized workspace root the call operates in.
	Workdir string
	// Sandbox confines exec-class tools when non-nil; filled by the
	// runtime from the Definition's sandbox settings.
	Sandbox *sandbox.Spec `json:"sandbox,omitempty"`
	// HiddenPaths are never read, listed, searched or written by file tools
	// (the engine sets the state directory); HiddenReadable are exceptions
	// inside them that may be read but not written (shipped skills).
	HiddenPaths    []string `json:"hidden_paths,omitempty"`
	HiddenReadable []string `json:"hidden_readable,omitempty"`
	// Progress optionally reports human-readable progress; may be nil.
	Progress func(text string)
	// Emit optionally lets a tool emit a domain event (e.g. plan.updated).
	// The runtime persists each emitted event in its own transaction; may
	// be nil.
	Emit func(eventType string, data any)
	// Custom optionally streams a live progress event to watchers (design
	// 21 T5): event "custom" {call_id, name, value}, never persisted and not
	// part of the model context; the engine drops events above 20/s or
	// 16 KiB. May be nil.
	Custom func(name string, value any) `json:"-"`
	// Procs launches background processes (bash run_in_background); nil
	// when the engine has no process manager.
	Procs ProcessStarter `json:"-"`
}

// Result is a tool's outcome, reported back to the model as a tool_result.
// Business failures set IsError rather than returning an error; only
// infrastructure failures return (typically *schema.Error) errors.
type Result struct {
	Content []schema.Block
	IsError bool
	// Usage, when set (e.g. by the `task` tool relaying a child run's
	// usage), is accumulated into the run's usage counters by the
	// runtime so budgets cover the whole run tree.
	Usage *schema.Usage `json:"usage,omitempty"`
	// EndTurn ends the current agent turn after this result commits. It is
	// reserved for control-transfer tools; ordinary tools must not set it.
	EndTurn bool `json:"end_turn,omitempty"`
}

// TextResult is a convenience for building a single text-block Result.
func TextResult(text string, isError bool) Result {
	return Result{
		Content: []schema.Block{{Type: schema.BlockText, Text: text}},
		IsError: isError,
	}
}

// Tool performs one operation the model may request.
type Tool interface {
	Spec() Spec
	Execute(ctx context.Context, c Call) (Result, error)
}

// LocalRouter is an optional Tool extension: RunsLocally reports that a
// call must execute in the engine even when the run's environment is
// remote (e.g. a file tool addressing a mounted virtual path).
type LocalRouter interface {
	RunsLocally(input json.RawMessage) bool
}

// RecoverableTool can determine, after a crash, whether a call whose result
// was never persisted actually took effect.
type RecoverableTool interface {
	Tool
	// Reconcile reports whether the call's outcome is known, and if so
	// what it was.
	Reconcile(ctx context.Context, c Call) (Result, bool /*known*/, error)
}

// Func wraps fn as a Tool with the given spec.
func Func(spec Spec, fn func(ctx context.Context, c Call) (Result, error)) Tool {
	return &funcTool{spec: spec, fn: fn}
}

type funcTool struct {
	spec Spec
	fn   func(context.Context, Call) (Result, error)
}

func (t *funcTool) Spec() Spec { return t.spec }
func (t *funcTool) Execute(ctx context.Context, c Call) (Result, error) {
	return t.fn(ctx, c)
}

// namePattern restricts tool names to provider-safe characters.
var namePattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

// Registry holds the tools available to agents.
type Registry struct {
	mu    sync.RWMutex
	tools map[string]Tool
}

// NewRegistry returns an empty Registry.
func NewRegistry() *Registry {
	return &Registry{tools: map[string]Tool{}}
}

// Register adds a tool. It fails on an invalid name or a duplicate.
func (r *Registry) Register(t Tool) error {
	name := t.Spec().Name
	if !namePattern.MatchString(name) {
		return schema.Errorf(schema.CodeInvalidInput,
			"invalid tool name %q", name)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, dup := r.tools[name]; dup {
		return schema.Errorf(schema.CodeStateConflict,
			"tool %q already registered", name)
	}
	r.tools[name] = t
	return nil
}

// Put adds or replaces a tool under its spec name (register-or-replace
// for runtime-managed tools such as platform toolsets).
func (r *Registry) Put(t Tool) error {
	name := t.Spec().Name
	if !namePattern.MatchString(name) {
		return schema.Errorf(schema.CodeInvalidInput,
			"invalid tool name %q", name)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tools[name] = t
	return nil
}

// Remove unregisters a tool by name; reports whether it existed.
func (r *Registry) Remove(name string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.tools[name]
	delete(r.tools, name)
	return ok
}

// Get looks up a tool by name.
func (r *Registry) Get(name string) (Tool, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	t, ok := r.tools[name]
	return t, ok
}

// All returns every registered tool.
func (r *Registry) All() []Tool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Tool, 0, len(r.tools))
	for _, t := range r.tools {
		out = append(out, t)
	}
	return out
}

// Defs returns model tool definitions sorted by name.
func (r *Registry) Defs() []model.ToolDef {
	r.mu.RLock()
	defer r.mu.RUnlock()
	defs := make([]model.ToolDef, 0, len(r.tools))
	for _, t := range r.tools {
		s := t.Spec()
		defs = append(defs, model.ToolDef{
			Name:        s.Name,
			Description: s.Description,
			InputSchema: s.InputSchema,
		})
	}
	sort.Slice(defs, func(i, j int) bool { return defs[i].Name < defs[j].Name })
	return defs
}

// --- input validation ----------------------------------------------------

var schemaCache sync.Map // map[string]*jsonschema.Schema keyed by raw schema

// Validate checks input against spec.InputSchema. A spec without a schema
// accepts anything; empty input is treated as {}. Compile results are
// cached per schema document.
func Validate(spec Spec, input json.RawMessage) error {
	if len(spec.InputSchema) == 0 {
		return nil
	}
	if len(input) == 0 {
		input = json.RawMessage(`{}`)
	}
	sch, err := compileSchema(spec.InputSchema)
	if err != nil {
		return err
	}
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(input))
	if err != nil {
		return schema.Errorf(schema.CodeInvalidInput,
			"tool %s input is not valid JSON: %v", spec.Name, err)
	}
	if err := sch.Validate(doc); err != nil {
		return schema.Errorf(schema.CodeInvalidInput,
			"tool %s input failed schema validation: %v", spec.Name, err)
	}
	return nil
}

func compileSchema(raw json.RawMessage) (*jsonschema.Schema, error) {
	key := string(raw)
	if v, ok := schemaCache.Load(key); ok {
		return v.(*jsonschema.Schema), nil
	}
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, schema.Errorf(schema.CodeInvalidInput,
			"invalid tool input schema: %v", err)
	}
	c := jsonschema.NewCompiler()
	const url = "https://threads3.invalid/input-schema.json"
	if err := c.AddResource(url, doc); err != nil {
		return nil, schema.Wrap(err, schema.CodeInvalidInput, "invalid tool input schema")
	}
	sch, err := c.Compile(url)
	if err != nil {
		return nil, schema.Wrap(err, schema.CodeInvalidInput, "invalid tool input schema")
	}
	actual, _ := schemaCache.LoadOrStore(key, sch)
	return actual.(*jsonschema.Schema), nil
}
