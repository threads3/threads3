package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/threads3/framework/acp"
	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/local"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/presets"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/sandbox"
)

// acpCmd serves the coding agent over the Agent Client Protocol on stdio
// (design 21 T4): editors launch `threads3 acp` and talk JSON-RPC to it.
// Nothing but protocol messages may go to stdout.
func acpCmd(args []string) {
	fs := flag.NewFlagSet("acp", flag.ExitOnError)
	workspace := fs.String("w", ".", "workspace dir (engine state lives in <workspace>/.threads3)")
	mode := fs.String("mode", "suggest", "policy mode: suggest|auto-edit|full-auto|plan (suggest asks the editor before writes)")
	sb := fs.String("sandbox", "workspace-write", "sandbox mode for commands")
	provider := fs.String("provider", "", "anthropic | openai | openrouter | <compat name>")
	modelName := fs.String("m", "", "model name (THREADS3_MODEL)")
	baseURL := fs.String("base-url", "", "api base url (OPENAI_BASE_URL)")
	fs.Parse(args)
	spec, err := presets.ResolveProvider(os.Getenv, *provider, *modelName, *baseURL, "")
	if err != nil {
		fatal(err)
	}
	ws, err := filepath.Abs(*workspace)
	if err != nil {
		fatal(err)
	}
	cli, err := local.Open(context.Background(), local.Config{
		Workspace: ws, Model: presets.BuildModel(spec), Coding: true, Engine: runtime.Config{SandboxRoots: sandboxRoots()},
	})
	if err != nil {
		fatal(err)
	}
	defer cli.Close()
	srv := &acp.Server{Engine: cli.Engine, Name: "threads3",
		Definition: func(cwd string) (agent.Definition, error) {
			if cwd != ws {
				return agent.Definition{}, fmt.Errorf("this agent serves %s (start it with -w for another directory)", ws)
			}
			return presets.CodingDefinition(policy.Mode(*mode), sandbox.Mode(*sb)), nil
		}}
	ctx := runtime.WithScope(context.Background(), "local")
	if err := srv.Serve(ctx, os.Stdin, os.Stdout); err != nil {
		fatal(err)
	}
}
