package main

// `threads3 mcp ls|trust` — MCP server management (§8).

import (
	"fmt"
	"os"
)

func mcpCmd(args []string, workspace string) {
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "usage: threads3 mcp ls | trust")
		os.Exit(2)
	}
	switch args[0] {
	case "ls":
		mcpLs(workspace)
	case "trust":
		if err := mcpTrust(workspace); err != nil {
			fatal(err)
		}
	default:
		fmt.Fprintln(os.Stderr, "usage: threads3 mcp ls | trust")
		os.Exit(2)
	}
}

// mcpLs and mcpTrust are implemented in mcpcmd.go (§8 wiring).
