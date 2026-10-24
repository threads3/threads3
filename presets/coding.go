// Package presets holds the shared, opinionated configuration used by
// the CLI, the HTTP server and the eval harness: the default coding
// agent definition, its system prompt, sandbox writable roots and
// provider/model resolution from flags and environment.
package presets

import (
	"os"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/local"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/sandbox"
)

// CodingDefinition is the default coding agent (registered on the server
// as agent "coding"). extraTools are dynamically registered tool names
// (e.g. MCP server tools) discovered after local.Open.
func CodingDefinition(mode policy.Mode, sb sandbox.Mode, extraTools ...string) agent.Definition {
	return agent.Definition{
		Name: "coding", Instructions: SystemPrompt,
		Tools:   append(local.CodingToolNames(), extraTools...),
		Policy:  policy.Config{Mode: mode},
		Sandbox: sb,
	}
}

// SandboxRoots are extra writable roots granted to workspace-write
// sandboxes so typical dev commands keep working inside them: the Go
// build and module caches (when set via env) plus the user cache dir.
func SandboxRoots() []string {
	var roots []string
	for _, env := range []string{"GOCACHE", "GOMODCACHE"} {
		if v := os.Getenv(env); v != "" {
			roots = append(roots, v)
		}
	}
	if d, err := os.UserCacheDir(); err == nil && d != "" {
		roots = append(roots, d)
	}
	return roots
}
