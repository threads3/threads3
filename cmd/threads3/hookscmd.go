package main

// `threads3 hooks ls|trust` — mirrors `mcp ls|trust` (§hooks): ls lists
// user + trusted-project hook entries; trust pins the workspace
// hooks.json digest in <configDir>/trusted-hooks.json.

import (
	"fmt"

	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/internal/configdir"
)

func hooksCmd(args []string, workspace string) {
	if len(args) == 0 || args[0] == "ls" {
		res, err := hooks.Load(configdir.Dir(), workspace)
		if err != nil {
			fatal(err)
		}
		for _, skipped := range res.Skipped {
			fmt.Println("hooks: warning:", skipped)
		}
		n := 0
		for _, ev := range []string{hooks.EventPreToolUse, hooks.EventPostToolUse} {
			for _, h := range res.ByEvent[ev] {
				n++
				fmt.Printf("%s  %-12s  %-16s  %s\n", h.Scope, ev, h.Matcher, h.Command)
			}
		}
		if n == 0 {
			fmt.Println("no hooks configured")
		}
		return
	}
	if args[0] == "trust" {
		digest, err := hooks.TrustProject(configdir.Dir(), workspace)
		if err != nil {
			fatal(err)
		}
		fmt.Printf("trusted .threads3/hooks.json (sha256:%s)\n", digest[:16])
		return
	}
	fatal(fmt.Errorf("unknown hooks subcommand %q (ls|trust)", args[0]))
}
