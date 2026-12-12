// Package agent defines the immutable agent definition and its canonical
// digest.
package agent

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/sandbox"
)

// DefaultMaxTurns bounds the model-call loop when Budget.MaxTurns is zero.
const DefaultMaxTurns = 50

// Budget bounds a run's consumption. Zero fields mean "no limit" except
// MaxTurns, which defaults to DefaultMaxTurns via Normalize.
type Budget struct {
	// MaxTurns caps model calls.
	MaxTurns int `json:"max_turns,omitempty"`
	// MaxInputTokens bounds cumulative input-side tokens (input plus
	// cache-read/cache-write).
	MaxInputTokens int64 `json:"max_input_tokens,omitempty"`
	// MaxOutputTokens bounds cumulative output tokens (output plus
	// reasoning).
	MaxOutputTokens int64 `json:"max_output_tokens,omitempty"`
	// MaxActiveTime bounds wall time spent in the running state; waiting
	// and queued time do not count. Serialized as nanoseconds.
	MaxActiveTime time.Duration `json:"max_active_time,omitempty"`
}

// Definition describes an agent. Tool instances are referenced by name and
// resolved against a registry at run time, keeping the definition
// serializable and digestible.
type Definition struct {
	Name         string   `json:"name"`
	Instructions string   `json:"instructions"`
	Tools        []string `json:"tools"`           // registered tool names
	Model        string   `json:"model,omitempty"` // "" selects the default model
	// FallbackModels names up to three registered models tried in order
	// when the primary's call fails retryably before any content streamed.
	FallbackModels  []string        `json:"fallback_models,omitempty"`
	MaxOutputTokens int             `json:"max_output_tokens,omitempty"`
	Thinking        *model.Thinking `json:"thinking,omitempty"`
	// Sampling (nil = the model's default). Adapters drop them where the
	// provider refuses them (reasoning / extended thinking requests).
	Temperature *float64 `json:"temperature,omitempty"`
	TopP        *float64 `json:"top_p,omitempty"`
	// Stop lists up to four sequences that end a reply when generated.
	Stop   []string      `json:"stop,omitempty"`
	Policy policy.Config `json:"policy"`
	Budget Budget        `json:"budget,omitempty"`
	// Compaction tunes when the engine compacts this agent's context
	// (nil = the engine's engine.Config.CompactAt). It cannot turn
	// compaction off: a context over the window would fail the run.
	Compaction *Compaction `json:"compaction,omitempty"`
	// Sandbox confines exec-class tools; ModeNone means trusted-local.
	Sandbox sandbox.Mode `json:"sandbox,omitempty"`
	// SandboxNetwork allows outbound network inside the sandbox.
	SandboxNetwork bool `json:"sandbox_network,omitempty"`
	// Skills restricts the skills offered to this agent (exact names or
	// globs; empty = every skill of the engine's catalog). A sub-agent
	// without its own list inherits its parent's.
	Skills []string `json:"skills,omitempty"`
	// OnRefusal decides what a refusal (a reply with stop_reason refusal,
	// reported by the provider) does once every fallback model refused too:
	// "" keeps the refusal as the answer, "fail" fails the run (or the
	// graph model node) with model_refused. A refusal always tries the
	// fallback models first.
	OnRefusal string `json:"on_refusal,omitempty"`
	// Graph names a registered workflow graph; when set, the run is
	// driven by the graph executor instead of the agent turn loop.
	Graph string `json:"graph,omitempty"`
	// Environment names a remote device environment; its remote-capable
	// tools execute there (engine.Config.Remote) instead of locally.
	Environment string `json:"environment,omitempty"`
	// SubAgents are the sub-agents the `task` tool may spawn: a bare Name
	// resolves a registered collaborator (which keeps its own tool set),
	// other fields declare one inline. A child run inherits the parent's
	// workdir; its own fields override instructions / model.
	SubAgents []SubAgent `json:"sub_agents,omitempty"`
	// NoGeneralPurpose drops the generic sub-agent every harness offers
	// by default (only SubAgents may then be spawned).
	NoGeneralPurpose bool `json:"no_general_purpose,omitempty"`
	// Handoffs lists the agents this one may hand the conversation to
	// with the `handoff` tool (design 22 F4; resolved like SubAgents).
	Handoffs []string `json:"handoffs,omitempty"`
	// FileTools limits the filesystem tools a deep harness offers (empty =
	// all, and no harness for a definition without deep capabilities).
	FileTools []string `json:"file_tools,omitempty"`
	// Memory names the memory backend paths offered (see deep.WithMemory).
	Memory []string `json:"memory,omitempty"`
	// Remote names registered remote sub-agents this agent may delegate
	// background tasks to (deep.Host.Remote).
	Remote []string `json:"remote,omitempty"`
	// Agent names a code-built agent registered on the host
	// (deep.Host.Agents); when set the deep capability fields must
	// be empty — the registered options say everything.
	Agent string `json:"agent,omitempty"`
	// Version distinguishes releases of a code agent in the digest (the
	// code itself cannot be hashed).
	Version string `json:"version,omitempty"`
	// Extensions carries opaque, namespaced configuration for layers
	// above the runtime (e.g. a platform); the runtime never interprets it.
	Extensions map[string]json.RawMessage `json:"extensions,omitempty"`
	// Workdir is the absolute directory this run's tools and sandbox work in;
	// "" selects the engine workdir. It must lie strictly inside one of
	// engine.Config.WorkdirRoots. Sub-agents always inherit the parent's.
	Workdir string `json:"workdir,omitempty"`
	// Output declares a structured final answer: the engine offers a
	// synthetic final-answer tool whose input schema is Output.Schema; a
	// valid call ends the run with Result/Output set to the canonical JSON.
	Output *OutputSpec `json:"output,omitempty"`
}

// Compaction limits for Definition.Compaction.
const (
	MinCompactAt     = 0.5
	MaxCompactAt     = 0.95
	MinCompactTokens = 8000
)

// Compaction is an agent's context-compaction trigger: the context is
// summarized once its estimate exceeds At of the model's window, or
// MaxTokens (whichever comes first).
type Compaction struct {
	// At is the share of the context window (MinCompactAt–MaxCompactAt;
	// 0 = the engine's).
	At float64 `json:"at,omitempty"`
	// MaxTokens compacts earlier, once the estimated context exceeds it
	// (≥ MinCompactTokens; 0 = only At), e.g. to keep requests cheap.
	MaxTokens int64 `json:"max_tokens,omitempty"`
}

// Validate checks the ranges (nil is valid).
func (c *Compaction) Validate() error {
	if c == nil {
		return nil
	}
	if c.At != 0 && (c.At < MinCompactAt || c.At > MaxCompactAt) {
		return fmt.Errorf("compaction.at must be %.2f–%.2f, got %v", MinCompactAt, MaxCompactAt, c.At)
	}
	if c.MaxTokens != 0 && c.MaxTokens < MinCompactTokens {
		return fmt.Errorf("compaction.max_tokens must be at least %d, got %d", MinCompactTokens, c.MaxTokens)
	}
	return nil
}

// SubAgent is a sub-agent a definition may spawn through `task`.
type SubAgent struct {
	// Name resolves the registered agent (or the inline declaration's
	// name the caller may also name in Handoffs etc).
	Name string `json:"name"`
	// Description tells the parent when to delegate (shown to the model).
	Description string `json:"description,omitempty"`
	// SystemPrompt overrides the child's instructions.
	SystemPrompt string `json:"system_prompt,omitempty"`
	// Model is a model name ("" = the parent's model).
	Model string `json:"model,omitempty"`
	// Background offers the sub-agent to start_async_task instead of task.
	Background bool `json:"background,omitempty"`
	// ResponseSchema is the host-owned JSON report contract enforced for
	// synchronous task delegation to this sub-agent. Unlike a model-supplied
	// task response_schema, it is part of the registered definition and cannot
	// be weakened by parent model input.
	ResponseSchema json.RawMessage `json:"response_schema,omitempty"`
}

// SubAgentNames lists the sub-agent names (graph validation, allowlist
// diagnostics).
func (d Definition) SubAgentNames() []string {
	var out []string
	for _, sa := range d.SubAgents {
		out = append(out, sa.Name)
	}
	return out
}

// NamedSubAgents converts name-only sub-agent references.
func NamedSubAgents(names ...string) []SubAgent {
	if len(names) == 0 {
		return nil
	}
	out := make([]SubAgent, len(names))
	for i, n := range names {
		out[i].Name = n
	}
	return out
}

// OutputSpec names and shapes the structured final answer.
type OutputSpec struct {
	// Name is the synthetic tool's name (default "final_answer").
	Name string `json:"name,omitempty"`
	// Description describes the expected answer (shown to the model).
	Description string `json:"description,omitempty"`
	// Schema is a JSON Schema; the top level must be an object.
	Schema json.RawMessage `json:"schema"`
}

// OutputName is the default synthetic-tool name.
const OutputName = "final_answer"

// Normalize returns a copy of d with defaults applied (Budget.MaxTurns
// defaults to DefaultMaxTurns).
func (d Definition) Normalize() Definition {
	if d.Budget.MaxTurns <= 0 {
		d.Budget.MaxTurns = DefaultMaxTurns
	}
	if d.Output != nil && d.Output.Name == "" {
		o := *d.Output // the caller's spec stays untouched
		o.Name = OutputName
		d.Output = &o
	}
	// FallbackModels: dedupe, drop the primary, cap at three.
	if len(d.FallbackModels) > 0 {
		seen := map[string]bool{d.Model: true}
		var fb []string
		for _, f := range d.FallbackModels {
			if f == "" || seen[f] {
				continue
			}
			seen[f] = true
			fb = append(fb, f)
		}
		if len(fb) > 3 {
			fb = fb[:3]
		}
		d.FallbackModels = fb
	}
	return d
}

// CanonicalJSON returns the definition's canonical JSON encoding:
// defaults applied and the tool list sorted. The receiver's Tools slice
// is not mutated.
func (d Definition) CanonicalJSON() []byte {
	n := d.Normalize()
	tools := append([]string(nil), n.Tools...)
	sort.Strings(tools)
	canonical := struct {
		Name            string          `json:"name"`
		Instructions    string          `json:"instructions"`
		Tools           []string        `json:"tools"`
		Model           string          `json:"model,omitempty"`
		Budget          Budget          `json:"budget"`
		MaxOutputTokens int             `json:"max_output_tokens,omitempty"`
		Thinking        *model.Thinking `json:"thinking,omitempty"`
		Policy          policy.Config   `json:"policy"`
		Sandbox         sandbox.Mode    `json:"sandbox,omitempty"`
		SandboxNetwork  bool            `json:"sandbox_network,omitempty"`
		Graph           string          `json:"graph,omitempty"`
		Environment     string          `json:"environment,omitempty"`
		// omitempty: adding an optional field must not change existing
		// digests (stored runs and content-addressed graph names use them).
		SubAgents  []SubAgent                 `json:"sub_agents,omitempty"`
		Extensions map[string]json.RawMessage `json:"extensions,omitempty"`
		Workdir    string                     `json:"workdir,omitempty"`
		Fallback   []string                   `json:"fallback_models,omitempty"`
		Handoffs   []string                   `json:"handoffs,omitempty"`
		OnRefusal  string                     `json:"on_refusal,omitempty"`
		Skills     []string                   `json:"skills,omitempty"`
		FileTools  []string                   `json:"file_tools,omitempty"`
		Memory     []string                   `json:"memory,omitempty"`
		Remote     []string                   `json:"remote,omitempty"`
		NoGeneral  bool                       `json:"no_general_purpose,omitempty"`
		Agent      string                     `json:"agent,omitempty"`
		Version    string                     `json:"version,omitempty"`
		Temp       *float64                   `json:"temperature,omitempty"`
		TopP       *float64                   `json:"top_p,omitempty"`
		Stop       []string                   `json:"stop,omitempty"`
		Output     *OutputSpec                `json:"output,omitempty"`
		Compaction *Compaction                `json:"compaction,omitempty"`
	}{
		Name:            n.Name,
		Instructions:    n.Instructions,
		Tools:           tools,
		Model:           n.Model,
		Budget:          n.Budget,
		MaxOutputTokens: n.MaxOutputTokens,
		Thinking:        n.Thinking,
		Policy:          n.Policy,
		Sandbox:         n.Sandbox,
		SandboxNetwork:  n.SandboxNetwork,
		Graph:           n.Graph,
		Environment:     n.Environment,
		SubAgents:       sortedSubAgents(n.SubAgents),
		Fallback:        n.FallbackModels,
		Handoffs:        sortedCopy(n.Handoffs),
		OnRefusal:       n.OnRefusal,
		Skills:          sortedCopy(n.Skills),
		FileTools:       sortedCopy(n.FileTools),
		Memory:          sortedCopy(n.Memory),
		Remote:          sortedCopy(n.Remote),
		NoGeneral:       n.NoGeneralPurpose,
		Agent:           n.Agent,
		Version:         n.Version,
		Temp:            n.Temperature,
		TopP:            n.TopP,
		Stop:            n.Stop,
		Output:          n.Output,
		Compaction:      n.Compaction,
		Extensions:      n.Extensions,
		Workdir:         n.Workdir,
	}
	// json.Marshal on a struct is deterministic; map keys sort lexically.
	b, _ := json.Marshal(canonical)
	return b
}

// Digest returns the sha256 hex of CanonicalJSON.
func (d Definition) Digest() string {
	sum := sha256.Sum256(d.CanonicalJSON())
	return hex.EncodeToString(sum[:])
}

func sortedSubAgents(in []SubAgent) []SubAgent {
	if len(in) == 0 {
		return nil
	}
	out := append([]SubAgent(nil), in...)
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func sortedCopy(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := append([]string(nil), in...)
	sort.Strings(out)
	return out
}
