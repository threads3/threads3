package main

// `threads3 research` — the general deep-research agent (design 10).

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/threads3/framework/local"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/presets"
	"github.com/threads3/framework/research"
	"github.com/threads3/framework/runtime"
)

func researchCmd(args []string) {
	fs := flag.NewFlagSet("research", flag.ExitOnError)
	workspace := fs.String("w", ".", "workspace dir (the notebook lives in <workspace>/<dir>)")
	dir := fs.String("dir", "research", "notebook directory, relative to the workspace")
	corpus := fs.String("corpus", "", "local document directory to search and read")
	allowFetch := fs.Bool("allow-fetch", false, "allow fetching http(s) sources")
	searxng := fs.String("searxng", "", "SearXNG base URL for web search (implies --allow-fetch)")
	mode := fs.String("mode", "auto-edit", "policy mode: suggest|auto-edit|full-auto|plan")
	provider := fs.String("provider", "", "anthropic | openai | openrouter | <compat name>")
	modelName := fs.String("m", "", "model name (THREADS3_MODEL)")
	baseURL := fs.String("base-url", "", "api base url (OPENAI_BASE_URL)")
	fs.Parse(args)
	question := strings.TrimSpace(strings.Join(fs.Args(), " "))
	if question == "" {
		fmt.Fprintln(os.Stderr, "usage: threads3 research [--corpus DIR] [--allow-fetch | --searxng URL] \"question\"")
		os.Exit(2)
	}
	spec, err := presets.ResolveProvider(os.Getenv, *provider, *modelName, *baseURL, "")
	if err != nil {
		fatal(err)
	}
	ws, err := filepath.Abs(*workspace)
	if err != nil {
		fatal(err)
	}
	rcfg := research.Config{Dir: *dir, AllowFetch: *allowFetch || *searxng != ""}
	if *corpus != "" {
		if rcfg.Corpus, err = filepath.Abs(*corpus); err != nil {
			fatal(err)
		}
	}
	if *searxng != "" {
		rcfg.Searcher = research.SearXNG{BaseURL: *searxng}
	}
	if rcfg.Corpus == "" && rcfg.Searcher == nil {
		fatal(fmt.Errorf("research needs a source: --corpus DIR and/or --searxng URL"))
	}
	cli, err := local.Open(context.Background(), local.Config{
		Workspace: ws, Model: presets.BuildModel(spec), Coding: true,
		Tools: research.Tools(rcfg), Engine: runtime.Config{SandboxRoots: sandboxRoots()},
	})
	if err != nil {
		fatal(err)
	}
	defer cli.Close()
	src := "corpus=" + rcfg.Corpus
	if rcfg.Searcher != nil && rcfg.Corpus == "" {
		src = "web search"
	}
	fmt.Printf("threads3 research | %s | %s | notebook=%s\n", spec.Describe(), src,
		filepath.Join(ws, *dir))
	ctx := runtime.WithScope(context.Background(), "local")
	ref, err := cli.Start(ctx, presets.ResearchDefinition(policy.Mode(*mode)), question, "")
	if err != nil {
		fatal(err)
	}
	session(ctx, cli.Engine, ref.RunID)
	fmt.Printf("\nreport: %s\n", filepath.Join(ws, *dir, "report.md"))
}
