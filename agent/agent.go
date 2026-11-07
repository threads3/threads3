// Package agent defines the immutable agent definition and its canonical
// digest.
package agent

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
	"time"

	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/sandbox"
)

// DefaultMaxTurns bounds the model-call loop when MaxTurns is zero.
const DefaultMaxTurns = 50

// Budget bounds a run's consumption. Zero fields mean "no limit" except
// MaxTurns, which defaults to DefaultMaxTurns via Normalize.
type Budget struct {
	// MaxTurns caps model calls; supersedes the legacy Definition.MaxTurns.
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
	FallbackModels []string `json:"fallback_models,omitempty"`
	// MaxTurns is the legacy turns cap; Budget.MaxTurns supersedes it.
	MaxTurns        int             `json:"max_turns,omitempty"`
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
	// tools execute there (runtime.Config.Remote) instead of locally.
	Environment string `json:"environment,omitempty"`
	// SubAgents is the allowlist of named agents the `task` tool may
	// spawn. When set, names outside it are rejected and named
	// collaborators keep their own declared tool set.
	SubAgents []string `json:"sub_agents,omitempty"`
	// Handoffs lists the agents this one may hand the conversation to
	// with the `handoff` tool (design 22 F4; resolved like SubAgents).
	Handoffs []string `json:"handoffs,omitempty"`
	// Extensions carries opaque, namespaced configuration for layers
	// above the runtime (e.g. a platform); the runtime never interprets it.
	Extensions map[string]json.RawMessage `json:"extensions,omitempty"`
	// Workdir is the absolute directory this run's tools and sandbox work in;
	// "" selects the engine workdir. It must lie strictly inside one of
	// runtime.Config.WorkdirRoots. Sub-agents always inherit the parent's.
	Workdir string `json:"workdir,omitempty"`
	// Output declares a structured final answer: the engine offers a
	// synthetic final-answer tool whose input schema is Output.Schema; a
	// valid call ends the run with Result/Output set to the canonical JSON.
	Output *OutputSpec `json:"output,omitempty"`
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

// Normalize returns a copy of d with defaults applied: the legacy
// MaxTurns folds into Budget.MaxTurns (which then defaults to
// DefaultMaxTurns) and is mirrored back so old readers still work.
func (d Definition) Normalize() Definition {
	if d.Budget.MaxTurns <= 0 {
		d.Budget.MaxTurns = d.MaxTurns
	}
	if d.Budget.MaxTurns <= 0 {
		d.Budget.MaxTurns = DefaultMaxTurns
	}
	d.MaxTurns = d.Budget.MaxTurns
	if d.Output != nil && d.Output.Name == "" {
		d.Output.Name = OutputName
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

// Digest returns the sha256 hex of the definition's canonical JSON
// encoding: defaults applied and the tool list sorted. The receiver's
// Tools slice is not mutated.
func (d Definition) Digest() string {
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
		// omitempty keeps the digest of definitions without these
		// fields identical to earlier releases.
		SubAgents  []string                   `json:"sub_agents,omitempty"`
		Extensions map[string]json.RawMessage `json:"extensions,omitempty"`
		Workdir    string                     `json:"workdir,omitempty"`
		Fallback   []string                   `json:"fallback_models,omitempty"`
		Handoffs   []string                   `json:"handoffs,omitempty"`
		OnRefusal  string                     `json:"on_refusal,omitempty"`
		Skills     []string                   `json:"skills,omitempty"`
		Temp       *float64                   `json:"temperature,omitempty"`
		TopP       *float64                   `json:"top_p,omitempty"`
		Stop       []string                   `json:"stop,omitempty"`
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
		SubAgents:       sortedCopy(n.SubAgents),
		Fallback:        n.FallbackModels,
		Handoffs:        sortedCopy(n.Handoffs),
		OnRefusal:       n.OnRefusal,
		Skills:          sortedCopy(n.Skills),
		Temp:            n.Temperature,
		TopP:            n.TopP,
		Stop:            n.Stop,
		Extensions:      n.Extensions,
		Workdir:         n.Workdir,
	}
	// json.Marshal on a struct is deterministic; map keys sort lexically.
	b, _ := json.Marshal(canonical)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func sortedCopy(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := append([]string(nil), in...)
	sort.Strings(out)
	return out
}
