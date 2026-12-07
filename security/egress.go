package security

import (
	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/internal/egressscan"
	"github.com/threads3/threads3/tool"
)

// EgressOptions configures execution-boundary egress policy overrides.
type EgressOptions struct {
	// Overrides replaces a tool's declared egress policy by tool name.
	Overrides map[string]*tool.EgressPolicy
	// BlockSensitiveURL controls the tainted-context credential/high-entropy
	// URL guard. nil means true.
	BlockSensitiveURL *bool
}

type egressMiddleware struct{ cfg EgressOptions }

// Egress returns middleware that installs egress policy metadata on a copy
// of each tool call. Enforcement happens inside the agent's durable tool
// execution boundary after secret substitution, so neither URL plaintext nor
// substituted credentials can bypass the check. Network clients should
// additionally use netguard.Options.Egress so redirects and hardcoded
// requests are checked at round-trip time.
func Egress(cfg EgressOptions) agent.Middleware { return egressMiddleware{cfg: cfg} }

// Name implements agent.Middleware.
func (m egressMiddleware) Name() string { return "security.egress" }

// WrapTool implements agent.ToolWrapper.
func (m egressMiddleware) WrapTool(next agent.ToolHandler) agent.ToolHandler {
	return func(c durable.Ctx, call *agent.ToolCall) (agent.ToolOutcome, error) {
		block := true
		if m.cfg.BlockSensitiveURL != nil {
			block = *m.cfg.BlockSensitiveURL
		}
		cp := *call
		cp.BlockSensitiveURL = block
		cp.BlockSensitiveURLSet = true
		if override, ok := m.cfg.Overrides[call.Name]; ok {
			cp.Egress = override
			cp.EgressSet = true
		}
		return next(c, &cp)
	}
}

// SensitiveURL reports whether raw contains credential-like parameter names
// or a long high-entropy URL component. It is heuristic evidence for egress
// prevention, not a secrecy proof.
func SensitiveURL(raw string) bool { return egressscan.Sensitive(raw) }
