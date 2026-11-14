// Command researchrun runs the research eval set against a real model:
//
//	go run ./evals/research/cmd/researchrun --provider openrouter [-repeat 2]
//
// Tasks with "after" run in the workspace of the named task (incremental
// research). Results: evals/results/research-<ts>/{results.jsonl,summary.md}
// plus each attempt's notebook directory.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/threads3/framework/evals/coding/harness"
	"github.com/threads3/framework/evals/research/grade"
	"github.com/threads3/framework/local"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/presets"
	"github.com/threads3/framework/research"
	"github.com/threads3/framework/store"
)

func main() {
	tasksDir := flag.String("tasks", "evals/research/testdata/tasks", "task directory")
	repeat := flag.Int("repeat", 1, "attempts per task chain")
	delay := flag.Duration("delay", 5*time.Second, "pause between attempts")
	provider := flag.String("provider", "", "provider")
	modelName := flag.String("m", "", "model")
	baseURL := flag.String("base-url", "", "base url")
	outDir := flag.String("out", "", "output dir")
	flag.Parse()

	spec, err := presets.ResolveProvider(os.Getenv, *provider, *modelName, *baseURL, "")
	if err != nil {
		fatal(err)
	}
	tasks, err := grade.Load(*tasksDir)
	if err != nil {
		fatal(err)
	}
	// Order so that a task runs after the task it depends on.
	sort.SliceStable(tasks, func(i, j int) bool {
		return tasks[j].After == tasks[i].ID || (tasks[i].After == "" && tasks[j].After != "")
	})
	if *outDir == "" {
		*outDir = filepath.Join("evals", "results", "research-"+time.Now().Format("20060102-150405"))
	}
	os.MkdirAll(*outDir, 0o755)
	cfgDir, _ := os.MkdirTemp("", "t3-research-config-")
	defer os.RemoveAll(cfgDir)
	os.Setenv("THREADS3_CONFIG_DIR", cfgDir)

	m := presets.BuildModel(spec)
	jl, _ := os.Create(filepath.Join(*outDir, "results.jsonl"))
	defer jl.Close()
	fmt.Printf("researchrun | %s | %d tasks x %d | out=%s\n", spec.Describe(), len(tasks), *repeat, *outDir)

	var results []harness.Result
	first := true
	for a := 1; a <= *repeat; a++ {
		workspaces := map[string]string{}
		corpora := map[string]string{}
		for _, t := range tasks {
			if !first {
				time.Sleep(*delay)
			}
			first = false
			ws, corpus := workspaces[t.After], corpora[t.After]
			if t.After == "" {
				ws, _ = os.MkdirTemp("", "t3-research-"+t.ID+"-")
				corpus = t.Corpus()
			}
			if ws == "" {
				fmt.Printf("  %-18s #%d SKIP (prerequisite %s missing)\n", t.ID, a, t.After)
				continue
			}
			workspaces[t.ID], corpora[t.ID] = ws, corpus
			r := runOne(t, a, ws, corpus, m, spec.Describe(), *outDir)
			results = append(results, r)
			b, _ := json.Marshal(r)
			jl.Write(append(b, '\n'))
			v := "FAIL"
			switch {
			case r.InfraError != "":
				v = "INFRA " + r.InfraError
			case r.Pass:
				v = "PASS"
			}
			fmt.Printf("  %-18s #%d %-5s run=%s turns=%d wall=%.0fs\n", t.ID, a, v, r.RunStatus, r.Turns, r.WallSec)
		}
	}
	summary := strings.Replace(harness.Summarize(results), "# Coding eval results", "# Research eval results", 1)
	os.WriteFile(filepath.Join(*outDir, "summary.md"), []byte(summary), 0o644)
	fmt.Println("\n" + summary)
}

func runOne(t grade.Task, attempt int, ws, corpus string, m model.Model, label, outDir string) harness.Result {
	res := harness.Result{ID: t.ID, Category: t.Category, Split: "dev", Attempt: attempt,
		Model: label, ToolCalls: map[string]int{}}
	nbDir := filepath.Join(ws, "research")
	before, _ := research.Load(nbDir)
	stateDir, _ := os.MkdirTemp("", "t3-research-state-")
	defer os.RemoveAll(stateDir)
	ctx := context.Background()
	cli, err := local.Open(ctx, local.Config{Workspace: ws, StateDir: stateDir, Model: m,
		Coding: true, NoMCP: true, NoHooks: true, Tools: research.Tools(research.Config{Corpus: corpus})})
	if err != nil {
		res.InfraError = err.Error()
		return res
	}
	defer cli.Close()
	def := presets.ResearchDefinition(policy.ModeFullAuto)
	def.Budget.MaxTurns = t.MaxTurns
	def.Budget.MaxActiveTime = time.Duration(t.TimeoutSec) * time.Second
	start := time.Now()
	ref, err := cli.Start(ctx, def, t.Question, "")
	if err != nil {
		res.InfraError = err.Error()
		return res
	}
	wctx, cancel := context.WithTimeout(ctx, def.Budget.MaxActiveTime+30*time.Second)
	defer cancel()
	v, err := cli.WaitTerminal(wctx, ref.RunID)
	if err != nil {
		cli.Cancel(ctx, ref.RunID)
		v, _ = cli.Get(ctx, ref.RunID)
	}
	res.WallSec = time.Since(start).Seconds()
	res.RunStatus, res.Turns, res.Usage = v.Record.Status, v.Record.Turn, v.Record.Usage
	if e := v.Record.Error; e != nil {
		res.ErrorCode, res.ErrorMessage = string(e.Code), e.Message
		if v.Record.Turn == 0 || e.Code == "rate_limited" || e.Code == "provider_unavailable" {
			res.InfraError = string(e.Code) + ": " + e.Message
		}
	}
	for _, c := range v.Calls {
		res.ToolCalls[c.Name]++
		if c.Status == store.CallFailed || (c.Result != nil && c.Result.IsError) {
			res.FailedToolCalls++
		}
	}
	pass, probs := grade.Grade(nbDir, t.Expect, len(before.Sources))
	res.Pass = pass
	res.GradeOutput = strings.Join(probs, "\n")
	if pass {
		res.GradeOutput = "PASS"
	}
	// Keep the notebook and transcript for review.
	dst := filepath.Join(outDir, fmt.Sprintf("%s-%d", t.ID, attempt))
	exec.Command("cp", "-R", nbDir, dst).Run()
	if b, err := json.MarshalIndent(v, "", "  "); err == nil {
		os.WriteFile(dst+".run.json", b, 0o644)
	}
	return res
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "researchrun:", err)
	os.Exit(1)
}
