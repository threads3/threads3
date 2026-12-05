// Package hostbridge wires package deep's host-only assembly options to
// package deep/host without exporting engine-internal hooks from deep.
package hostbridge

import (
	"context"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/skills"
	"github.com/threads3/threads3/tool"
)

// Waker is an optional marker implemented by host-managed RemoteAgents
// whose completion wakes the supervisor directly without polling.
type Waker interface{ WakesSupervisor() }

var (
	WithCompaction         func(agent.Middleware) any
	WithLean               func() any
	WithSubAgentMiddleware func(...agent.Middleware) any
	WithHostSkills         func(cat func(context.Context) *skills.Catalog, resolve func(string, *agent.Runtime) []tool.Tool) any
	WithMemoryTools        func([]tool.Tool) any
	MarkHostedSubAgent     func(sub any) any
	SubAgentTools          func() []tool.Tool
)
