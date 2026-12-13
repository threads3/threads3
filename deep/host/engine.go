package host

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/assets"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/deep/internal/hostbridge"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/store"
	"github.com/threads3/threads3/tool"
)

// ExtDeep is the legacy definition extension marking a deep agent
// (agent.Definition Extensions key). It is read — stored runs keep it —
// but no longer written.
const ExtDeep = "threads3.deep"

// GeneralPrompt is the general-purpose sub-agent's default instructions.
const GeneralPrompt = deep.GeneralPrompt

func deepOn(def agent.Definition) bool {
	if _, ok := def.Extensions[ExtDeep]; ok || def.Agent != "" || def.NoGeneralPurpose ||
		len(def.FileTools) > 0 || len(def.Memory) > 0 || len(def.Remote) > 0 {
		return true
	}
	return slices.ContainsFunc(def.SubAgents, declared)
}

func declared(sa agent.SubAgent) bool {
	// A response schema is itself a declaration: it customizes even the
	// otherwise default general-purpose specialist and must not be skipped as
	// a mere name reference. Treating it as undeclared would both drop the
	// schema and bypass validation of an invalid synchronous-schema/background
	// combination.
	return sa.Description != "" || sa.SystemPrompt != "" || sa.Model != "" || len(sa.ResponseSchema) > 0
}

// SubAgentTools are the tools of deep's sub-agent capability (task and
// the background task tools) for catalogs and lookups of a host that
// assembles definitions: specs only.
func SubAgentTools() []tool.Tool {
	return hostbridge.SubAgentTools()
}

func generalName(name string) bool { return name == deep.GeneralPurpose || name == "general" }

func generalOffered(def agent.Definition) bool {
	if def.NoGeneralPurpose {
		return false
	}
	return deepOn(def) || len(def.SubAgents) == 0 || slices.ContainsFunc(def.SubAgents, func(s agent.SubAgent) bool { return generalName(s.Name) })
}

// EngineAgent is a deep agent built in Go served by a host engine under a
// name (Host.Agents): its definition only names it (EngineDefinition).
type EngineAgent struct {
	Model   string
	Options []deep.Option
	Version string
}

// EngineDefinition is the agent definition that runs a registered code
// agent on the engine.
func EngineDefinition(name string, a EngineAgent, pol policy.Config) agent.Definition {
	return agent.Definition{Name: name, Model: a.Model, Policy: pol, Agent: name, Version: a.Version}
}

// BackgroundRuns runs a harness' background tasks as engine child runs.
type BackgroundRuns interface {
	Start(ctx context.Context, c tool.Call, child agent.Definition, prompt, description, key string) (runID string, err error)
	Status(ctx context.Context, scope, runID string) (status, result string, err error)
	Update(ctx context.Context, scope, runID, text string) (newRunID string, err error)
	Cancel(ctx context.Context, scope, runID string) error
}

// Harnesses keeps one assembled harness per definition name for a host
// running many definitions.
type Harnesses struct {
	host  Host
	mu    sync.Mutex
	cache map[string]hostEntry
}

// NewHarnesses assembles definitions on h.
func NewHarnesses(h Host) *Harnesses { return &Harnesses{host: h} }

type hostEntry struct {
	key     string
	models  []model.Model
	hs      *deep.Harness
	retired []*deep.Harness
}

// Middleware is def's assembled stack (its tools offered by a
// deep_tools middleware).
func (h *Harnesses) Middleware(def agent.Definition) []agent.Middleware {
	hs, err := h.Get(def)
	if err != nil {
		return []agent.Middleware{failedHarness{err}}
	}
	mws := hs.Middleware
	if len(hs.Tools) > 0 {
		mws = append([]agent.Middleware{toolsMW(hs.Tools)}, mws...)
	}
	return mws
}

// Check reports why def's harness cannot be assembled here.
func (h *Harnesses) Check(def agent.Definition) error { return h.host.CheckDefinition(def) }

// Close releases every cached and replaced harness.
func (h *Harnesses) Close() error {
	h.mu.Lock()
	cache := h.cache
	h.cache = nil
	h.mu.Unlock()
	var errs []error
	for _, e := range cache {
		errs = append(errs, e.hs.Close())
		for _, retired := range e.retired {
			errs = append(errs, retired.Close())
		}
	}
	return errors.Join(errs...)
}

// Get returns def's harness, assembling it when the definition or one of
// its resolved models changed (built outside the lock).
func (h *Harnesses) Get(def agent.Definition) (*deep.Harness, error) {
	models, err := h.host.models(def)
	if err != nil {
		return nil, err
	}
	refs, err := assetRefsOf(h.host, def)
	if err != nil {
		return nil, err
	}
	key := def.Digest() + "/" + assetRefsDigest(refs)
	h.mu.Lock()
	e, ok := h.cache[def.Name]
	h.mu.Unlock()
	if ok && e.key == key && slices.EqualFunc(e.models, models, model.Same) {
		return e.hs, nil
	}
	host := h.host
	host.AssetRefs = func(agent.Definition) ([]assets.Ref, error) { return slices.Clone(refs), nil }
	hs, err := host.assemble(def, models)
	if err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if cur, ok := h.cache[def.Name]; ok {
		if cur.key == key && slices.EqualFunc(cur.models, models, model.Same) {
			hs.Close()
			return cur.hs, nil
		}
		// A replaced harness can still belong to an in-flight run. The cache
		// owns it until Close rather than disconnecting that run's tools.
		cur.retired = append(cur.retired, cur.hs)
		cur.hs = hs
		cur.key = key
		cur.models = models
		h.cache[def.Name] = cur
		return hs, nil
	}
	if h.cache == nil {
		h.cache = map[string]hostEntry{}
	}
	h.cache[def.Name] = hostEntry{key: key, models: models, hs: hs}
	return hs, nil
}

func assetRefsOf(h Host, def agent.Definition) ([]assets.Ref, error) {
	if h.AssetRefs == nil {
		return nil, nil
	}
	refs, err := h.AssetRefs(def)
	return slices.Clone(refs), err
}

func assetRefsDigest(refs []assets.Ref) string {
	if len(refs) == 0 {
		return ""
	}
	refs = slices.Clone(refs)
	slices.SortFunc(refs, func(a, b assets.Ref) int {
		if a.Kind != b.Kind {
			return cmp.Compare(a.Kind, b.Kind)
		}
		if a.Name != b.Name {
			return cmp.Compare(a.Name, b.Name)
		}
		if a.Version != b.Version {
			return cmp.Compare(a.Version, b.Version)
		}
		return cmp.Compare(a.Digest, b.Digest)
	})
	raw, _ := json.Marshal(refs)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

type toolsMW []tool.Tool

func (toolsMW) Name() string         { return "deep_tools" }
func (t toolsMW) Tools() []tool.Tool { return t }

type failedHarness struct{ err error }

func (failedHarness) Name() string { return "deep_harness" }

func (f failedHarness) WrapModel(agent.ModelHandler) agent.ModelHandler {
	return func(context.Context, *agent.ModelRequest) (*agent.ModelResponse, error) { return nil, f.err }
}

func (h Host) child(parent agent.Definition, scope, name string) (agent.Definition, bool) {
	i := slices.IndexFunc(parent.SubAgents, func(s agent.SubAgent) bool { return s.Name == name })
	if i >= 0 && declared(parent.SubAgents[i]) {
		sa := parent.SubAgents[i]
		instructions := sa.SystemPrompt
		if generalName(name) && instructions == "" {
			// The serializable general-purpose declaration has no way to
			// distinguish "no instruction override" from an intentionally empty
			// prompt. Schema/model/permission-only customizations must therefore
			// inherit the same hosted default that an undeclared general-purpose
			// child would use, rather than turning the specialist into an
			// instructionless agent merely because it declared a response schema.
			instructions = cmp.Or(h.GeneralPrompt, GeneralPrompt)
		}
		child := agent.Definition{Name: name, Model: cmp.Or(sa.Model, parent.Model), Policy: parent.Policy,
			Tools: removeTask(parent.Tools), NoGeneralPurpose: true, Instructions: instructions}
		return child, true
	}
	gp := generalName(name) && generalOffered(parent)
	if i < 0 && !gp {
		return agent.Definition{}, false
	}
	if h.SubAgents != nil {
		if d, ok := h.SubAgents(scope, name); ok {
			return d, true
		}
	}
	if !gp {
		return agent.Definition{}, false
	}
	prompt := cmp.Or(h.GeneralPrompt, GeneralPrompt)
	if deepOn(parent) {
		return agent.Definition{Name: deep.GeneralPurpose, Model: parent.Model, Policy: parent.Policy, Tools: removeTask(parent.Tools),
			NoGeneralPurpose: true, Instructions: prompt}, true
	}
	child := parent
	child.Name, child.Instructions = deep.GeneralPurpose, prompt
	child.Tools = removeTask(parent.Tools)
	child.SubAgents, child.Handoffs, child.Output = nil, nil, nil
	return child, true
}

func removeTask(tools []string) []string {
	return slices.DeleteFunc(slices.Clone(tools), func(n string) bool { return n == "task" })
}

type engineBackground struct {
	runs  BackgroundRuns
	child func(scope string) (agent.Definition, bool)
}

var _ hostbridge.Waker = engineBackground{}

func (engineBackground) WakesSupervisor() {}

func splitRun(id string) (scope, run string) {
	scope, run, _ = strings.Cut(id, "\n")
	return scope, run
}

func (b engineBackground) Start(ctx context.Context, key, text string) (string, error) {
	c, ok := tool.CallFrom(ctx)
	if !ok {
		return "", fmt.Errorf("deep: background task outside a tool call")
	}
	child, ok := b.child(c.Scope)
	if !ok {
		return "", fmt.Errorf("deep: unknown background sub-agent")
	}
	run, err := b.runs.Start(ctx, c, child, text, text, c.RunID+"/deep-async/"+c.CallID)
	if err != nil {
		return "", err
	}
	return c.Scope + "\n" + run, nil
}

func (b engineBackground) Status(ctx context.Context, id string) (string, string, error) {
	scope, run := splitRun(id)
	st, res, err := b.runs.Status(ctx, scope, run)
	if err != nil {
		return "", "", err
	}
	switch st {
	case store.RunSucceeded:
		return deep.TaskSuccess, res, nil
	case store.RunFailed:
		return deep.TaskError, res, nil
	case store.RunCancelled:
		return deep.TaskCancelled, "", nil
	case store.RunWaiting:
		return deep.TaskWaiting, "", nil
	}
	return deep.TaskRunning, "", nil
}

func (b engineBackground) Update(ctx context.Context, id, text string) (string, error) {
	scope, run := splitRun(id)
	next, err := b.runs.Update(ctx, scope, run, text)
	if err != nil {
		return "", err
	}
	return scope + "\n" + next, nil
}

func (b engineBackground) Cancel(ctx context.Context, id string) error {
	scope, run := splitRun(id)
	return b.runs.Cancel(ctx, scope, run)
}
