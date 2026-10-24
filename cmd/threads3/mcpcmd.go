package main

// `threads3 mcp ls|trust` implementations (§8): ls loads the mcp.json
// files, connects briefly to each server and prints era/tool-count/
// status; trust records the workspace config digest in
// <configDir>/trusted-mcp.json.

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/threads3/framework/internal/configdir"
	"github.com/threads3/framework/mcp"
)

func mcpLs(workspace string) {
	res, err := mcp.Load(configdir.Dir(), workspace)
	if err != nil {
		fatal(err)
	}
	for _, skipped := range res.Skipped {
		fmt.Println("mcp: warning:", skipped)
	}
	if len(res.Configs) == 0 {
		fmt.Println("no MCP servers configured")
		return
	}
	type row struct {
		name, era string
		tools     int
		status    string
	}
	var rows []row
	var servers []*mcp.Server
	defer func() {
		for _, s := range servers {
			s.Close()
		}
	}()
	for _, cfg := range res.Configs {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		srv, err := mcp.Connect(ctx, cfg, mcp.Options{})
		cancel()
		if err != nil {
			rows = append(rows, row{cfg.Name, "-", 0, "failed: " + err.Error()})
			continue
		}
		servers = append(servers, srv)
		rows = append(rows, row{cfg.Name, string(srv.Era()), srv.ToolCount(), srv.StatusLine()})
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].name < rows[j].name })
	fmt.Printf("%-20s %-8s %-6s %s\n", "SERVER", "ERA", "TOOLS", "STATUS")
	for _, r := range rows {
		fmt.Printf("%-20s %-8s %-6d %s\n", r.name, r.era, r.tools, r.status)
	}
}

func mcpTrust(workspace string) error {
	digest, err := mcp.TrustProject(configdir.Dir(), workspace)
	if err != nil {
		return err
	}
	fmt.Printf("trusted %s (sha256 %s)\n", workspace, digest[:16])
	return nil
}
