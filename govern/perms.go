package govern

import "github.com/threads3/framework/agentkit"

// Permission presets for the usual trust tiers of a middleware config's
// source (pass one to agentkit.Restrict or BuildEnv.Permissions). The engine
// only enforces a grant; choosing it is the host's policy.
var (
	// PermsNone: request shaping, guards, state and notes only.
	PermsNone = agentkit.Permissions{}
	// PermsProject: what the declarative built-ins need, for a
	// repository's (trust-pinned) config file — no routing, no input
	// rewriting, no tool grants, no network.
	PermsProject = agentkit.Permissions{agentkit.PermFinish, agentkit.PermRejectReply, agentkit.PermEditReply, agentkit.PermHistoryEdit}
	// PermsTenant: PermsProject plus network, for agent configs edited by
	// a platform's members (deliveries go through the host's guarded
	// notifier).
	PermsTenant = agentkit.Permissions{agentkit.PermFinish, agentkit.PermRejectReply, agentkit.PermEditReply, agentkit.PermHistoryEdit, agentkit.PermNetwork}
)
