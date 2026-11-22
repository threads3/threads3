// Package engine implements the threads3 execution engine: the scheduler,
// the turn loop (model → policy → tools), approvals, steering, recovery
// and the event log. Hosts embed it through local.Open, serve it over HTTP with
// package server, or reach it with package client.
package engine

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/blob"
	"github.com/threads3/threads3/graph"
	"github.com/threads3/threads3/hooks"
	"github.com/threads3/threads3/instructions"
	"github.com/threads3/threads3/memory"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/modelio"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/sandbox"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/skills"
	"github.com/threads3/threads3/store"
	"github.com/threads3/threads3/tool"
)

// HookRunner evaluates PreToolUse/PostToolUse hooks outside DB
// transactions; nil means none.
type HookRunner interface {
	Pre(ctx context.Context, toolName string, input json.RawMessage, runID, taskID, workdir string) hooks.PreOutcome
	Post(ctx context.Context, toolName string, input json.RawMessage, runID, taskID, workdir, resText string, isErr bool) hooks.PostOutcome
}

// Config configures an Engine.
type Config struct {
	// Hooks is the optional tool-hook runner (user/project hooks.json).
	Hooks HookRunner
	// DefinitionHooks, when set, resolves an extra hook runner for one run's
	// definition (e.g. a platform's per-agent policy in Definition.Extensions).
	// It returns nil for "no policy"; effectOf reports a registered tool's
	// effect class ("" when unknown). Merged with Hooks: strictest wins.
	DefinitionHooks func(def agent.Definition, effectOf func(tool string) string) HookRunner
	// EventSink receives every persisted engine event after its commit
	// (nil disables). It must be non-blocking — the engine does not wait
	// for consumers; implementations drop or batch asynchronously.
	EventSink func(scope string, ev schema.Event)
	Store     store.Store
	// Models maps names to model instances; DefaultModel selects the
	// fallback when Definition.Model is empty.
	Models       map[string]model.Model
	DefaultModel string
	// Tools is the registry resolving Definition tool names.
	Tools *tool.Registry
	// Workdir is the workspace root passed to tool calls.
	Workdir string
	// WorkdirRoots bounds agent.Definition.Workdir: a run's own working
	// directory must lie strictly inside one of these roots (symlinks
	// resolved). Empty: per-run workdirs are rejected.
	WorkdirRoots []string
	// MaxActiveRuns bounds concurrent workers; zero defaults to 8.
	MaxActiveRuns int
	// Clock supplies timestamps; nil uses time.Now.
	Clock func() time.Time
	// Retry tunes the model-call retry loop.
	Retry model.RetryConfig
	// Logger receives diagnostic logs; nil discards.
	Logger *slog.Logger
	// Blobs stores offloaded tool output; nil disables offload and the
	// built-in read_blob tool.
	Blobs blob.Store
	// InlineLimit is the per-text-block byte threshold for blob offload;
	// zero defaults to 16 KiB.
	InlineLimit int
	// ResultsMount: the coding file tools mount ResultsMount(Store, Blobs)
	// at ResultsPrefix, so offload markers also name the result as a file
	// (read_file with line paging, grep).
	ResultsMount bool
	// StateDir is the engine state directory; sandboxed tool calls get
	// it as a DenyWrite root.
	StateDir string
	// Sandbox wraps exec-class tool calls; nil uses sandbox.Default().
	Sandbox sandbox.Sandbox
	// AgentMiddleware is agentkit middleware every agent run uses (design
	// 23: agentkit middleware is the interface going forward, e.g. the
	// agentkit/prebuilt catalog); DefinitionAgentMiddleware adds
	// per-definition agentkit middleware after it. Their notes become
	// middleware.applied events.
	AgentMiddleware           []agentkit.Middleware
	DefinitionAgentMiddleware func(def agent.Definition) []agentkit.Middleware
	// Deep is the host's part of the engine's deep assembly: definitions
	// with deep capabilities (or naming a code agent) run with the
	// deep.Assemble harness, hosted by the engine (DeepConfig).
	Deep DeepConfig
	// SubThreadScopes are kernel store scopes where agentkit middleware
	// keeps sub-agent threads of a run's thread (`<scope>/<run>/task/…`,
	// deep's task): they are deleted when the run finalizes.
	SubThreadScopes []string
	// InheritDefinition, when set, adjusts a sub-agent's definition from
	// its parent's after the engine tightened it (task tool and graph
	// agent nodes) — e.g. to carry the parent's guard middleware config
	// into the child. The result is persisted with the child run, so the
	// inheritance survives recovery. It must not loosen the child.
	InheritDefinition func(parent, child agent.Definition) agent.Definition
	// ModelIO keeps the raw provider exchange of every recorded model
	// call (nil: off); RecordModelIO selects the runs (nil: all).
	ModelIO       *modelio.Store
	RecordModelIO func(def agent.Definition) bool
	// DefaultSandbox is the sandbox of definitions that leave Sandbox
	// empty; "" keeps the historical meaning (no sandbox).
	DefaultSandbox sandbox.Mode
	// RequireSandbox refuses local exec-class calls whose sandbox resolves
	// to none (multi-tenant servers: an unsandboxed bash runs as the
	// server's user, outside the workspace).
	RequireSandbox bool
	// SandboxRoots are extra writable paths granted to workspace-write
	// sandboxes (e.g. Go caches).
	SandboxRoots []string
	// PolicyRules supplies extra approval rules consulted at decision
	// time — the host's live permission list (user / project rules
	// editable while runs are in flight). They are appended to every
	// definition's rules at each gate, so a saved rule applies to the
	// next call of an already-running turn.
	PolicyRules func() []policy.Rule
	// Guard is an optional leadership channel (e.g. a Postgres advisory
	// lock via postgres.Store.AcquireGuard): when it closes, the engine
	// stops claiming/dispatching and shuts down gracefully. Nil disables.
	Guard <-chan struct{}
	// ModelProfiles adapt each turn's request to the model it uses
	// (system-prompt additions, tool descriptions); see ModelProfile.
	ModelProfiles []ModelProfile
	// Interpreter enables the js_eval tool (JavaScript in QuickJS/WASM with
	// checked programmatic tool calling; see InterpreterConfig). Nil disables.
	Interpreter *InterpreterConfig
	// NodeCache stores graph node outputs with a Cache policy (design 22
	// F3); nil uses an in-process LRU (1000 entries).
	NodeCache NodeCache
	// MultiInstance lets several engines share one store (design 20; the
	// store must implement store.Liveness — PostgreSQL). Each engine
	// heartbeats its epoch; recovery only takes runs whose owner's
	// heartbeat expired, and an engine that cannot heartbeat for LeaseTTL
	// closes itself (its runs move to a live engine). Use instead of Guard.
	MultiInstance bool
	// LeaseTTL is how long an epoch stays alive without a heartbeat
	// (default 30s; heartbeats every third of it).
	LeaseTTL time.Duration
	// Instructions loads project instruction files (AGENTS.md) injected
	// into a new task's first user message; nil disables.
	Instructions func() ([]instructions.File, error)
	// Skills is the fixed skill catalog; when set, the built-in skill
	// tool is registered and definitions listing "skill" get a Skills
	// section in their system prompt.
	Skills *skills.Catalog
	// SkillWriter, when set, registers skill_write: an agent saves what it
	// learned as a skill (name → files, SKILL.md included). The host
	// stores it (and may refuse, e.g. another agent's skill) and reloads
	// its catalog. skill_write is external_write: policy asks unless allowed.
	SkillWriter func(ctx context.Context, c tool.Call, name string, files map[string]string) error
	// SubAgents names the definitions the `task` tool may spawn
	// ("general" is derived from the parent when absent).
	SubAgents map[string]agent.Definition
	// SubAgentSource resolves named sub-agents dynamically (e.g. from a
	// versioned registry) after SubAgents; the `task` tool uses it for
	// definitions that carry a SubAgents allowlist.
	SubAgentSource func(scope, name string) (agent.Definition, bool)
	// MaxSubagentDepth bounds task-tool nesting; zero defaults to 1
	// (children cannot spawn grandchildren).
	MaxSubagentDepth int
	// MaxHandoffs bounds consecutive handoffs on a task (one user input);
	// zero defaults to 5.
	MaxHandoffs int
	// Prompts override the engine's model-facing instructions and notes.
	Prompts Prompts
	// CheckDefinition reports why this instance cannot run a definition
	// (e.g. a code agent it has not registered); nil = runnable. Listings
	// show it (Engine.CheckDefinition, GET /v1/agents "unavailable").
	CheckDefinition func(agent.Definition) error
	// CompactAt is the share of the model's context window at which the
	// engine compacts a run's context (0 = 0.85; negative = never, e.g.
	// when host middleware manages the context).
	CompactAt float64
	// Memory is the long-term memory store; when set, the memory_write /
	// memory_search / memory_delete tools are registered and a
	// <memories> block is injected into a new task's first run.
	Memory memory.Store
	// Graphs names workflow graphs; a Definition whose Graph field
	// matches a key here is executed by the graph executor. All graphs
	// are validated at New; an invalid graph fails startup.
	Graphs map[string]graph.Graph
	// GraphSource resolves additional workflow graphs by name, consulted
	// after Graphs. Graphs from a source must be immutable per name (e.g.
	// content-addressed): an in-flight run re-resolves its graph on every
	// step and after crash recovery. Source graphs are not validated at
	// New; callers use ValidateGraph/ValidateGraphSet before publishing.
	GraphSource func(name string) (graph.Graph, bool)
	// Funcs names the deterministic functions compute nodes call.
	Funcs map[string]graph.Func
	// BindDefinition, when set, rewrites every new run's definition for
	// the run's principal before it is persisted (e.g. a host rendering
	// trusted identity placeholders such as {{$user.id}} that callers must
	// not be able to supply). It must be deterministic and must not widen
	// the definition (tools, policy).
	BindDefinition func(scope, principal string, def agent.Definition) agent.Definition
	// ConsolidatePrincipal, when set, picks the principals whose sessions
	// ConsolidateMemory reviews (e.g. skip anonymous one-off visitors);
	// nil = all.
	ConsolidatePrincipal func(principal string) bool
	// Remote executes tool calls of definitions that name an
	// Environment on that remote device (see remote.Hub); nil means
	// remote environments are unavailable.
	Remote RemoteExecutor

	// CheckpointKey (32 bytes) seals the engine's kernel checkpoints and
	// records (agent and workflow threads) with AES-256-GCM
	// (checkpoint.Encrypted); nil stores them as plain JSON.
	CheckpointKey []byte

	// testHooks is reserved for tests (crash simulation); see hooks_test.
	testHooks *testHooks
}

// testHooks instrument internal boundaries for deterministic crash tests.
type testHooks struct {
	// afterOutputNudge runs inside the decision tx right after the
	// output.nudged event is appended; a non-nil return aborts the tx
	// (tests force a deterministic retry).
	afterOutputNudge func() error
	// afterDispatching runs right after a call is marked dispatching and
	// before the tool executes.
	afterDispatching func(runID, callID string)
	// beforeSettleEvent runs inside settleApprovalTx after the run row is
	// read and before approval.resolved takes the run-row lock; tests use
	// it to force a sibling CAS conflict on the run row.
	beforeSettleEvent func()
	// beforeCommit runs when the turn loop's commit node starts, after
	// the model reply was checkpointed (ctx = the worker's).
	beforeCommit func(ctx context.Context, runID string)
}

// RemoteExecutor runs tool calls on a remote device environment.
type RemoteExecutor interface {
	// Handles reports whether the named tool can execute remotely;
	// other tools of a remote-environment run still execute locally.
	Handles(tool string) bool
	// Execute runs one call on environment env (a device id in scope).
	// The call's IdempotencyKey is the stable operation id the device
	// deduplicates on.
	Execute(ctx context.Context, scope, env string, spec tool.Spec, c tool.Call) (tool.Result, error)
}

// EnvRemoteExecutor is an optional RemoteExecutor capability: whether the
// named tool executes remotely in environment env (Handles answers for
// every environment at once). The engine prefers it, so a run whose
// environment names an unconfigured backend gets that backend's answer
// (capability_missing) instead of running the tool locally.
type EnvRemoteExecutor interface {
	HandlesIn(env, tool string) bool
}

// SubmitRequest is the input to Submit.
type SubmitRequest struct {
	// RequestID deduplicates submissions (T01); empty disables dedup.
	RequestID string
	// TaskID continues an existing task; empty creates a new task.
	TaskID     string
	Definition agent.Definition
	// Input is the first user message content.
	Input []schema.Block
	// ParentRunID/ParentCallID mark a sub-agent run spawned by a `task`
	// tool call. They are set by the runtime itself — the HTTP surface
	// never maps them from client input.
	ParentRunID  string
	ParentCallID string
	// Principal attributes the run to whoever it acts for (≤255 bytes;
	// e.g. "user:<id>"). Empty: PrincipalOf(ctx), else inherited from the
	// parent run (sub-agents) or the task's previous run.
	Principal string
	// Fork starts a NEW task whose first run begins with a copy of a
	// terminal run's messages before BeforeSeq, then Input. TaskID must be
	// empty.
	Fork *ForkFrom
	// Multitask is what happens when TaskID already has an active run
	// (LangGraph "double texting"): "" / MultitaskReject fails with
	// task_busy; MultitaskEnqueue queues the input as the next run;
	// MultitaskSteer delivers it into the active run; MultitaskInterrupt
	// cancels the active run and starts the new one from its context
	// (partial progress kept); MultitaskRollback cancels it and starts the
	// new one from the context before it (its contribution dropped; its
	// record stays for audit).
	Multitask string

	// continueFrom (rollback): copy context from this terminal run rather
	// than the task's latest; "-" = start fresh.
	continueFrom string
}

// Multitask strategies (SubmitRequest.Multitask).
const (
	MultitaskReject    = "reject"
	MultitaskEnqueue   = "enqueue"
	MultitaskSteer     = "steer"
	MultitaskInterrupt = "interrupt"
	MultitaskRollback  = "rollback"
)

// ForkFrom names where a forked task branches off: the source run and the
// seq of the user message that is replaced by the fork's input.
type ForkFrom struct {
	RunID     string `json:"run_id"`
	BeforeSeq int64  `json:"before_seq"`
	// Edits change the copied history before the fork continues (design 21
	// T1, "fork with modified state"): a message's text, or one tool
	// result's content. The source run is never modified.
	Edits []ForkEdit `json:"edits,omitempty"`
	// GraphStep forks a graph run's state instead of its messages
	// (LangGraph update_state): the step_key of a succeeded root step
	// whose state snapshot seeds the new run. The next node is derived
	// from that step's outgoing edges; earlier nodes do not re-run.
	// Requires the new definition to name the same graph.
	GraphStep string `json:"graph_step,omitempty"`
	// StatePatch merges into the snapshot before the fork continues,
	// each key through the graph field's reducer (like a node write).
	StatePatch map[string]json.RawMessage `json:"state_patch,omitempty"`
	// Interrupt cancels the source run first when it is still active
	// (otherwise an active source is a state_conflict).
	Interrupt bool `json:"interrupt,omitempty"`
}

// ForkEdit replaces part of one copied message (by seq): with CallID, the
// content of that tool_result block (marked as edited by a person);
// without, the message's text (its first text block; images and tool
// calls are kept).
type ForkEdit struct {
	Seq    int64  `json:"seq"`
	CallID string `json:"call_id,omitempty"`
	Text   string `json:"text"`
}

// TextInput builds a text-only input for Submit/Steer/Enqueue.
func TextInput(text string) []schema.Block {
	return []schema.Block{{Type: schema.BlockText, Text: text}}
}

// RunRef identifies a created run.
type RunRef struct {
	TaskID string `json:"task_id"`
	RunID  string `json:"run_id"`
}

// SteerInput targets an active run with mid-flight input.
type SteerInput struct {
	// InputID deduplicates the steer (T01-style).
	InputID string
	RunID   string
	Content []schema.Block
}

// EnqueueInput queues a follow-up run on a task.
type EnqueueInput struct {
	InputID string
	TaskID  string
	// Definition is used when the claimed input starts a fresh task or the
	// previous run is unavailable; otherwise the previous run's definition
	// is inherited.
	Definition *agent.Definition
	Content    []schema.Block
}

// Decision is an approval verdict.
type Decision struct {
	CallID          string
	Approve         bool
	Actor           string
	ExpectedVersion int64 // approval version; 0 disables the CAS check
	// ExpectedArgsHash binds the verdict to the arguments the caller
	// reviewed; a mismatch fails with state_conflict.
	ExpectedArgsHash string
	// Input, with Approve, replaces the call's arguments ("edit and
	// approve"). It must validate against the tool's schema and pass the
	// policy deny rules and pre-hooks again; the original arguments stay
	// recorded in the approval.resolved event.
	Input json.RawMessage
	// Message, with a rejection, tells the model why (design 22 F2,
	// ≤2000 characters); ignored on approval.
	Message string
	// Respond answers the call in the tool's place: Message is its
	// (successful) result and the tool does not run — for ask-user style
	// calls (agentkit.Respond). Not with Approve or Input.
	Respond bool
}

// Resolution actions for an unknown-effect call.
const (
	// ResolveRequery asks a RecoverableTool to re-check the call's
	// outcome; a known result updates the call, an unknown one keeps it
	// unknown and is recorded.
	ResolveRequery = "requery"
	// ResolveConfirmApplied saves the user's declaration that the call
	// took effect (requires Note) and marks it succeeded.
	ResolveConfirmApplied = "confirm_applied"
	// ResolveConfirmNotApplied saves the user's declaration that the
	// call never took effect (requires Note) and re-executes it.
	ResolveConfirmNotApplied = "confirm_not_applied"
	// ResolveAuthorizeRetry re-executes the call under explicit
	// duplicate-effect risk (requires RiskAcknowledged).
	ResolveAuthorizeRetry = "authorize_retry"
	// ResolveAbandon feeds an unknown-effect error result to the model
	// and fails the call.
	ResolveAbandon = "abandon"
)

// Resolution resolves an unknown-effect call after a crash.
type Resolution struct {
	CallID string
	// Action is one of the Resolve* constants.
	Action string
	// Note carries the user's declaration; required for
	// confirm_applied and confirm_not_applied.
	Note string
	// Actor names who issued the resolution (audit only).
	Actor string
	// RiskAcknowledged is required for authorize_retry.
	RiskAcknowledged bool
	// RequestID deduplicates submissions on (scope, request_id); an
	// empty value is replaced by a generated id.
	RequestID string
}

// PendingApproval is the presentation view of a pending approval: it
// joins the approval record with the call's name and input so clients can
// render and verify the request without a second lookup.
type PendingApproval struct {
	CallID    string          `json:"call_id"`
	RunID     string          `json:"run_id"`
	Name      string          `json:"name"`
	Input     json.RawMessage `json:"input"`
	ArgsHash  string          `json:"args_hash"`
	Version   int64           `json:"version"`
	ExpiresAt *time.Time      `json:"expires_at,omitempty"`
	// Reason explains policy classes (e.g. "discards uncommitted
	// changes"); empty for ordinary approvals.
	Reason string `json:"reason,omitempty"`
	// Rewrites are the prepare_tool_call rewrites of the input, in order:
	// the reviewer sees what the model proposed and who changed it.
	Rewrites []InputRewrite `json:"rewrites,omitempty"`
}

// InputRewrite is one middleware's rewrite of a tool call's input.
type InputRewrite struct {
	Middleware    string          `json:"middleware"`
	OriginalInput json.RawMessage `json:"original_input"`
}

// ChildRef summarizes a sub-agent run spawned by a `task` call.
type ChildRef struct {
	RunID string `json:"run_id"`
	// CallID is the parent's tool-call id that spawned the child.
	CallID    string `json:"call_id"`
	Status    string `json:"status"`
	TaskID    string `json:"task_id"`
	AgentName string `json:"agent,omitempty"`
}

// GraphView is the graph-execution snapshot inside RunView: the latest
// checkpoint plus every durable node step.
type GraphView struct {
	Version  int64                      `json:"version"`
	State    map[string]json.RawMessage `json:"state"`
	Frontier []string                   `json:"frontier"`
	Steps    []store.GraphStepRecord    `json:"steps"`
}

// RunView is a consistent snapshot of a run for inspection.
type RunView struct {
	Record   store.RunRecord       `json:"record"`
	Messages []store.MessageRecord `json:"messages"`
	Calls    []store.CallRecord    `json:"calls"`
	Pending  []PendingApproval     `json:"pending_approvals"`
	Children []ChildRef            `json:"children,omitempty"`
	// Reconciliations maps call_id → resolution audit history.
	Reconciliations map[string][]store.ReconciliationRecord `json:"reconciliations,omitempty"`
	// Graph is set for graph-driven runs once a checkpoint exists.
	Graph *GraphView `json:"graph,omitempty"`
}

type scopeKey struct{}

// WithScope attaches a scope (tenant/workspace partition) to ctx.
func WithScope(ctx context.Context, scope string) context.Context {
	return context.WithValue(ctx, scopeKey{}, scope)
}

// ScopeOf extracts the scope from ctx, defaulting to "local".
func ScopeOf(ctx context.Context) string {
	if s, ok := ctx.Value(scopeKey{}).(string); ok && s != "" {
		return s
	}
	return "local"
}

type principalKey struct{}

// WithPrincipal attributes runs submitted with ctx to principal (see
// SubmitRequest.Principal). Hosts set it from their authenticated caller.
func WithPrincipal(ctx context.Context, principal string) context.Context {
	return context.WithValue(ctx, principalKey{}, principal)
}

// PrincipalOf is the principal set by WithPrincipal ("" when none).
func PrincipalOf(ctx context.Context) string {
	p, _ := ctx.Value(principalKey{}).(string)
	return p
}

// --- event payloads -------------------------------------------------------

func eventData(v any) json.RawMessage {
	b, _ := json.Marshal(v)
	return b
}

type stateChangedData struct {
	From       string `json:"from"`
	To         string `json:"to"`
	WaitReason string `json:"wait_reason,omitempty"`
	Reason     string `json:"reason,omitempty"`
}

type inputData struct {
	InputID string `json:"input_id"`
	Mode    string `json:"mode"`
}

type messageData struct {
	MessageID  string `json:"message_id"`
	Seq        int64  `json:"seq"`
	StopReason string `json:"stop_reason,omitempty"`
	// Timing and accounting of the model call that produced the message
	// (omitted when unknown).
	Model      string        `json:"model,omitempty"`
	StartedAt  string        `json:"started_at,omitempty"`
	DurationMS int64         `json:"duration_ms,omitempty"`
	Usage      *schema.Usage `json:"usage,omitempty"`
	// FallbackFrom/Reason name the primary that failed over, when set.
	FallbackFrom   string `json:"fallback_from,omitempty"`
	FallbackReason string `json:"fallback_reason,omitempty"`
}

type toolData struct {
	CallID  string `json:"call_id"`
	Name    string `json:"name"`
	Idx     int    `json:"idx"`
	Attempt int    `json:"attempt,omitempty"`
	IsError bool   `json:"is_error,omitempty"`
	Note    string `json:"note,omitempty"`
}

type approvalData struct {
	CallID   string `json:"call_id"`
	Name     string `json:"name"`
	Decision string `json:"decision,omitempty"`
	Actor    string `json:"actor,omitempty"`
	Reason   string `json:"reason,omitempty"`
	// Edited approvals carry the reviewer's arguments and the original hash.
	Edited           bool            `json:"edited,omitempty"`
	Input            json.RawMessage `json:"input,omitempty"`
	OriginalArgsHash string          `json:"original_args_hash,omitempty"`
	// Responded: the reviewer answered in the tool's place.
	Responded bool `json:"responded,omitempty"`
}

type cleanupData struct {
	Killed int `json:"killed"`
	Lost   int `json:"lost"`
}

type runFinishedData struct {
	Status string `json:"status"`
	Result string `json:"result,omitempty"`
	// Output is the structured final answer (Definition.Output) — the
	// canonical JSON object; nil when the run has no structured output.
	Output  json.RawMessage  `json:"output,omitempty"`
	Error   *store.ErrorInfo `json:"error,omitempty"`
	Usage   schema.Usage     `json:"usage"`
	Cleanup cleanupData      `json:"cleanup"`
}

type childStartedData struct {
	CallID      string `json:"call_id"`
	ChildRunID  string `json:"child_run_id"`
	ChildTaskID string `json:"child_task_id"`
	Agent       string `json:"agent"`
	Description string `json:"description"`
}

type childCompletedData struct {
	CallID     string `json:"call_id"`
	ChildRunID string `json:"child_run_id"`
	Status     string `json:"status"`
}

type graphNodeData struct {
	Node    string `json:"node"`
	StepKey string `json:"step_key"`
	Branch  string `json:"branch,omitempty"`
	Status  string `json:"status,omitempty"`
	Error   string `json:"error,omitempty"`
}

type graphInterruptedData struct {
	Node    string `json:"node"`
	StepKey string `json:"step_key"`
	Prompt  string `json:"prompt,omitempty"`
}
