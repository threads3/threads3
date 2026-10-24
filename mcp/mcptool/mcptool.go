// Package mcptool adapts discovered MCP server tools into runtime
// tool.Tool instances registered under mcp__<server>__<tool>.
package mcptool

import (
	"context"
	"encoding/json"

	"github.com/threads3/framework/mcp"
	"github.com/threads3/framework/tool"
)

// adapter is one MCP tool exposed to the engine.
type adapter struct {
	server *mcp.Server
	def    mcp.ToolDef
	spec   tool.Spec
}

// FromServer wraps every discovered tool of an mcp.Server as a
// tool.Tool named mcp__<server>__<tool>, with the effect resolved from
// the server config (read_only_tools globs > trust_annotations +
// readOnlyHint > configured effect > external_write).
func FromServer(s *mcp.Server) []tool.Tool {
	cfg := s.Config()
	var out []tool.Tool
	for _, def := range s.ToolDefs() {
		name := mcp.ToolName(s.Name(), def.Name)
		desc := def.Description
		if desc == "" {
			desc = "MCP tool " + def.Name + " on server " + s.Name()
		}
		out = append(out, &adapter{
			server: s,
			def:    def,
			spec: tool.Spec{
				Name:        name,
				Description: desc + " (via MCP server " + s.Name() + ")",
				Effect:      cfg.EffectFor(def),
				InputSchema: def.InputSchema,
			},
		})
	}
	return out
}

func (a *adapter) Spec() tool.Spec { return a.spec }

func (a *adapter) Execute(ctx context.Context, call tool.Call) (tool.Result, error) {
	var args map[string]any
	if len(call.Input) > 0 {
		if err := json.Unmarshal(call.Input, &args); err != nil {
			return tool.TextResult("invalid MCP arguments: "+err.Error(), true), nil
		}
	}
	res, err := a.server.CallTool(ctx, a.def.Name, args)
	if err != nil {
		return tool.TextResult("MCP call failed: "+err.Error(), true), nil
	}
	return res, nil
}
