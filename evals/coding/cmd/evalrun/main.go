// Command evalrun runs the coding eval set against a real model and
// writes results.jsonl, summary.md and per-attempt transcripts/diffs.
//
//	go run ./evals/coding/cmd/evalrun --provider openrouter [-only 01-offbyone,03-csv-quotes] [-split dev] [-repeat 3]
//
// API keys come from the environment only (same resolution as the CLI).
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"time"

	"github.com/threads3/framework/evals/coding/harness"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/presets"
	"github.com/threads3/framework/sandbox"
)

func main() {
	tasksDir := flag.String("tasks", "evals/coding/testdata/tasks", "task directory")
	grader := flag.String("grader", "evals/coding/grade.sh", "grading script")
	only := flag.String("only", "", "comma-separated task ids")
	split := flag.String("split", "all", "dev | holdout | all")
	repeat := flag.Int("repeat", 1, "attempts per task")
	outDir := flag.String("out", "", "output dir (default evals/results/<timestamp>)")
	delay := flag.Duration("delay", 5*time.Second, "pause between attempts (rate limits)")
	provider := flag.String("provider", "", "anthropic | openai | openrouter | <compat>")
	modelName := flag.String("m", "", "model name")
	baseURL := flag.String("base-url", "", "api base url")
	mode := flag.String("mode", "full-auto", "policy mode")
	sb := flag.String("sandbox", "workspace-write", "sandbox mode")
	keep := flag.Bool("keep", false, "keep task workspaces")
	flag.Parse()

	spec, err := presets.ResolveProvider(os.Getenv, *provider, *modelName, *baseURL, "")
	if err != nil {
		fatal(err)
	}
	tasks, err := harness.LoadTasks(*tasksDir)
	if err != nil {
		fatal(err)
	}
	tasks = filter(tasks, *only, *split)
	if len(tasks) == 0 {
		fatal(fmt.Errorf("no tasks selected"))
	}
	if *outDir == "" {
		*outDir = filepath.Join("evals", "results", time.Now().Format("20060102-150405"))
	}
	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		fatal(err)
	}
	grade, err := filepath.Abs(*grader)
	if err != nil {
		fatal(err)
	}
	// Isolate config (memories, skills, MCP) from the real home.
	cfgDir, err := os.MkdirTemp("", "t3-eval-config-")
	if err != nil {
		fatal(err)
	}
	defer os.RemoveAll(cfgDir)
	os.Setenv("THREADS3_CONFIG_DIR", cfgDir)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	label := spec.Describe()
	opt := harness.Options{
		Model: presets.BuildModel(spec), ModelLabel: label,
		GradeScript: grade, OutDir: *outDir,
		Mode: policy.Mode(*mode), Sandbox: sandbox.Mode(*sb), KeepWorkspace: *keep,
	}
	jl, err := os.Create(filepath.Join(*outDir, "results.jsonl"))
	if err != nil {
		fatal(err)
	}
	defer jl.Close()

	fmt.Printf("evalrun | %s | %d tasks x %d | out=%s\n", label, len(tasks), *repeat, *outDir)
	var results []harness.Result
	first := true
	for a := 1; a <= *repeat; a++ {
		for _, t := range tasks {
			if ctx.Err() != nil {
				break
			}
			if !first {
				time.Sleep(*delay)
			}
			first = false
			r := harness.RunTask(ctx, t, a, opt)
			results = append(results, r)
			b, _ := json.Marshal(r)
			jl.Write(append(b, '\n'))
			verdict := "FAIL"
			switch {
			case r.InfraError != "":
				verdict = "INFRA " + r.InfraError
			case r.Pass:
				verdict = "PASS"
			}
			fmt.Printf("  %-28s #%d %-5s run=%s turns=%d wall=%.0fs\n",
				t.ID, a, verdict, r.RunStatus, r.Turns, r.WallSec)
		}
	}
	summary := harness.Summarize(results)
	_ = os.WriteFile(filepath.Join(*outDir, "summary.md"), []byte(summary), 0o644)
	fmt.Println()
	fmt.Println(summary)
}

func filter(tasks []harness.Task, only, split string) []harness.Task {
	want := map[string]bool{}
	for _, id := range strings.Split(only, ",") {
		if id = strings.TrimSpace(id); id != "" {
			want[id] = true
		}
	}
	var out []harness.Task
	for _, t := range tasks {
		if len(want) > 0 && !want[t.ID] {
			continue
		}
		if split != "all" && t.Split != split {
			continue
		}
		out = append(out, t)
	}
	return out
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "evalrun:", err)
	os.Exit(1)
}
