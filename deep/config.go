package deep

import (
	"context"
	"io"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/assets"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/ext"
	"github.com/threads3/threads3/integrations/model/provider"
	"github.com/threads3/threads3/kv"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/mcp"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/tool"
	"github.com/threads3/threads3/vault"
)

// Config is the declarative form of a deep agent. NewConfig and
// OpenConfig build the same agent as the With… options; the options stay
// source-compatible during the migration.
type Config struct {
	Name, SystemPrompt string
	Model              model.Model
	Tools              []tool.Tool
	Middleware         []agent.Middleware
	Assets             []assets.Ref

	Files       FilesConfig
	SubAgents   SubAgentsConfig
	Skills      SkillsConfig
	Memory      MemoryConfig
	Approval    ApprovalConfig
	Context     ContextConfig
	Persistence PersistenceConfig

	// Vault resolves {{secret:name}} templates inside tool execution and
	// redacts exact plaintext before durable outcomes are memoized.
	Vault vault.Vault

	MCP        []mcp.ServerConfig
	Extensions *ext.Host
	Profiles   *Profiles

	Interpreter       Interpreter
	WithoutMiddleware []string
	AgentOptions      []AgentOption
	Debug             io.Writer
}

// FilesConfig configures the filesystem capability. It is the existing
// FilesystemConfig shape: Backend, Tools, Dialect, Permissions and binary
// offloading (OffloadBinary/BlobRoot).
type FilesConfig = FilesystemConfig

// SubAgentsConfig configures synchronous, asynchronous and remote
// sub-agents. GeneralPurpose is nil for the default (enabled); set it to
// a pointer to false to drop the built-in general-purpose sub-agent.
type SubAgentsConfig struct {
	Agents         []SubAgent
	Async          []AsyncSubAgent
	Remote         []RemoteSubAgent
	GeneralPurpose *bool
	Runner         SubAgentRunner
	MaxRunning     int
	Wake           func(ctx context.Context, taskID string)
	WakePoll       time.Duration
}

// MemoryConfig configures memory inputs. Files are AGENTS.md-style files
// injected into prompts; Store is the long-term key/value store shared by
// the agent and its sub-agents.
type MemoryConfig struct {
	Files []string
	Store kv.Store
}

// ApprovalConfig configures human approval. InterruptOn names tools or
// globs with default settings; Configs gives per-tool settings and wins
// for the same pattern.
type ApprovalConfig struct {
	InterruptOn []string
	Configs     map[string]InterruptConfig
}

// ContextConfig configures context management. PromptCaching is the
// cache TTL passed to the prompt-caching middleware (empty = "5m", "off"
// disables caching).
type ContextConfig struct {
	Summarization   SummarizationConfig
	NoSummarization bool
	PromptCaching   string
}

// PersistenceConfig configures thread persistence and observability.
// Store is the thread-log store used by the agent and its sub-agents.
type PersistenceConfig struct {
	Store      log.Store
	Durability durable.Durability
	// Multitask overrides the default enqueue behavior. It is a pointer so
	// an explicit durable.MultitaskReject is distinguishable from an unset field.
	Multitask  *durable.Multitask
	RequestLog bool
}

func summarizationConfigured(sc SummarizationConfig) bool {
	return sc.Model != nil || sc.Trigger != 0 || sc.TriggerFraction != 0 || sc.KeepFraction != 0 ||
		sc.KeepMessages != 0 || sc.Prompt != "" || sc.Archive != nil
}

func filesConfigured(fc FilesConfig) bool {
	return fc.Backend != nil || fc.Tools != nil || len(fc.Permissions) != 0 ||
		fc.OffloadTokens != 0 || fc.OffloadBinary || fc.BlobRoot != "" || fc.Dialect != ""
}

func (c Config) options() []Option {
	var opts []Option
	if c.Name != "" {
		opts = append(opts, WithName(c.Name))
	}
	if c.SystemPrompt != "" {
		opts = append(opts, WithSystemPrompt(c.SystemPrompt))
	}
	if len(c.Tools) != 0 {
		opts = append(opts, WithTools(c.Tools...))
	}
	if len(c.Middleware) != 0 {
		opts = append(opts, WithMiddleware(c.Middleware...))
	}
	if len(c.Assets) != 0 {
		opts = append(opts, WithAssetRefs(c.Assets...))
	}
	if filesConfigured(c.Files) {
		opts = append(opts, WithFilesystem(c.Files))
	}
	if len(c.SubAgents.Agents) != 0 {
		opts = append(opts, WithSubAgents(c.SubAgents.Agents...))
	}
	if len(c.SubAgents.Async) != 0 {
		opts = append(opts, WithAsyncSubAgents(c.SubAgents.Async...))
	}
	if len(c.SubAgents.Remote) != 0 {
		opts = append(opts, WithRemoteSubAgents(c.SubAgents.Remote...))
	}
	if c.SubAgents.GeneralPurpose != nil && !*c.SubAgents.GeneralPurpose {
		opts = append(opts, WithoutGeneralPurpose())
	}
	if c.SubAgents.Runner != nil {
		opts = append(opts, WithSubAgentRunner(c.SubAgents.Runner))
	}
	if c.SubAgents.MaxRunning != 0 {
		opts = append(opts, WithMaxRunningTasks(c.SubAgents.MaxRunning))
	}
	if c.SubAgents.Wake != nil || c.SubAgents.WakePoll != 0 {
		opts = append(opts, WithWake(c.SubAgents.Wake, c.SubAgents.WakePoll))
	}
	if len(c.Skills.Dirs) != 0 {
		opts = append(opts, WithSkills(c.Skills.Dirs...))
	}
	if len(c.Skills.Tools) != 0 {
		opts = append(opts, WithSkillTools(c.Skills.Tools...))
	}
	if c.Skills.Resolve != nil {
		opts = append(opts, WithSkillToolResolver(c.Skills.Resolve))
	}
	if c.Skills.Backend != nil || c.Skills.Catalog != nil || c.Skills.GateOffered {
		sk := c.Skills
		opts = append(opts, func(c *config) error {
			c.skillBackend, c.skillCat, c.skillGate = sk.Backend, sk.Catalog, sk.GateOffered
			return nil
		})
	}
	if len(c.Memory.Files) != 0 {
		opts = append(opts, WithMemory(c.Memory.Files...))
	}
	if c.Memory.Store != nil {
		opts = append(opts, WithKVStore(c.Memory.Store))
	}
	if len(c.Approval.InterruptOn) != 0 {
		opts = append(opts, WithInterruptOn(c.Approval.InterruptOn...))
	}
	if len(c.Approval.Configs) != 0 {
		opts = append(opts, WithInterruptConfig(c.Approval.Configs))
	}
	if summarizationConfigured(c.Context.Summarization) {
		opts = append(opts, WithSummarization(c.Context.Summarization))
	}
	if c.Context.NoSummarization {
		opts = append(opts, WithoutSummarization())
	}
	if c.Context.PromptCaching != "" {
		pc := c.Context.PromptCaching
		opts = append(opts, func(c *config) error { c.promptCaching = pc; return nil })
	}
	if c.Persistence.Store != nil {
		opts = append(opts, WithSessionStore(c.Persistence.Store))
	}
	if c.Persistence.Durability != "" {
		opts = append(opts, WithDurability(c.Persistence.Durability))
	}
	if c.Persistence.Multitask != nil {
		opts = append(opts, WithMultitask(*c.Persistence.Multitask))
	}
	if c.Persistence.RequestLog {
		opts = append(opts, WithRequestLog())
	}
	if c.Vault != nil {
		opts = append(opts, WithVault(c.Vault))
	}
	if len(c.MCP) != 0 {
		opts = append(opts, WithMCPServers(c.MCP...))
	}
	if c.Extensions != nil {
		opts = append(opts, WithExtensions(c.Extensions))
	}
	if c.Profiles != nil {
		opts = append(opts, WithProfiles(c.Profiles))
	}
	if c.Interpreter != nil {
		opts = append(opts, WithInterpreter(c.Interpreter))
	}
	if len(c.WithoutMiddleware) != 0 {
		opts = append(opts, WithoutMiddleware(c.WithoutMiddleware...))
	}
	if c.Debug != nil {
		opts = append(opts, WithDebug(c.Debug))
	}
	if len(c.AgentOptions) != 0 {
		opts = append(opts, WithAgentOptions(c.AgentOptions...))
	}
	return opts
}

// NewConfig builds a deep agent from its declarative configuration.
func NewConfig(cfg Config) (*Agent, error) {
	return New(cfg.Model, cfg.options()...)
}

// OpenConfig resolves spec (see Open) and builds a deep agent from cfg.
// The resolved model is used as cfg.Model for this constructor.
func OpenConfig(spec string, cfg Config) (*Agent, error) {
	m, err := provider.Open(spec)
	if err != nil {
		return nil, err
	}
	cfg.Model = m
	return NewConfig(cfg)
}

// OpenWithConfig is OpenConfig with explicit provider options (see OpenWith).
func OpenWithConfig(spec string, pOpts ProviderOptions, cfg Config) (*Agent, error) {
	m, err := provider.OpenWith(spec, pOpts)
	if err != nil {
		return nil, err
	}
	cfg.Model = m
	return NewConfig(cfg)
}
