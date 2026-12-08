package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/threads3/threads3/assets"
	"github.com/threads3/threads3/evals"
	"github.com/threads3/threads3/improve"
	"github.com/threads3/threads3/internal/configdir"
	"github.com/threads3/threads3/log"
)

type stringListFlag []string

func (f *stringListFlag) String() string { return strings.Join(*f, ",") }
func (f *stringListFlag) Set(v string) error {
	*f = append(*f, v)
	return nil
}

func runImprove(ctx context.Context, args []string, stdout io.Writer) error {
	if len(args) != 0 && args[0] == "rollback" {
		return runImproveRollback(ctx, args[1:], stdout)
	}
	fs := flag.NewFlagSet("improve", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	storeDir := fs.String("store", "", "JSONL thread store directory")
	assetsDir := fs.String("assets", "", "git asset store directory")
	agentName := fs.String("agent", "", "agent name")
	assetKind := fs.String("asset-kind", "prompt", "primary asset kind")
	assetName := fs.String("asset-name", "", "primary asset name (default <agent>/system)")
	sinceFlag := fs.String("since", "", "evidence window (for example 24h or 7d)")
	runID := fs.String("run-id", "", "stable durable run id for resume")
	datasetPath := fs.String("dataset", "", "regression dataset JSONL")
	targetCommand := fs.String("target", "", "trusted target command; use {asset_file} for the candidate asset")
	targetAssetsFlag := fs.String("target-assets", "", "comma-separated kind/name assets the target wires (default primary only; all disables filtering)")
	evaluatorNames := fs.String("evaluators", "exact_match", "comma-separated evaluators")
	publish := fs.Bool("publish", false, "label passing candidates as candidate")
	promote := fs.Bool("promote", false, "label passing candidates as prod")
	label := fs.String("label", "candidate", "candidate label")
	minScore := fs.Float64("min-score", 0, "minimum mean score")
	maxCost := fs.Float64("max-cost-usd", 0, "maximum total cost in USD")
	maxLatency := fs.Int64("max-latency-ms", 0, "maximum p95 latency in milliseconds")
	output := fs.String("output", "", "write full JSON report to this file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("improve takes flags only")
	}
	report, err := executeImprove(ctx, improveCLIConfig{
		StoreDir: *storeDir, AssetsDir: *assetsDir, Agent: *agentName, AssetKind: *assetKind, AssetName: *assetName,
		Since: *sinceFlag, RunID: *runID, DatasetPath: *datasetPath, TargetCommand: *targetCommand, TargetAssets: *targetAssetsFlag, EvaluatorNames: *evaluatorNames,
		Publish: *publish, Promote: *promote, Label: *label, MinScore: *minScore, MaxCostUSD: *maxCost, MaxLatencyMS: *maxLatency,
	})
	if err != nil {
		return err
	}
	return writeImproveReport(stdout, *output, report)
}

type improveCLIConfig struct {
	StoreDir, AssetsDir, Agent, AssetKind, AssetName       string
	Since, RunID, DatasetPath, TargetCommand, TargetAssets string
	EvaluatorNames                                         string
	Publish, Promote                                       bool
	Label                                                  string
	MinScore, MaxCostUSD                                   float64
	MaxLatencyMS                                           int64
	Feedback                                               []string
	Iterations                                             int
}

func executeImprove(ctx context.Context, cfg improveCLIConfig) (*improve.Report, error) {
	if strings.TrimSpace(cfg.Agent) == "" {
		return nil, errors.New("improve requires --agent")
	}
	if cfg.AssetName == "" {
		cfg.AssetName = improve.DefaultPromptName(cfg.Agent)
	}
	threads, err := openImproveLogStore(cfg.StoreDir)
	if err != nil {
		return nil, err
	}
	assetStore, err := openImproveAssetStore(cfg.AssetsDir)
	if err != nil {
		return nil, err
	}
	window, err := parseSinceWindow(cfg.Since)
	if err != nil {
		return nil, err
	}
	for _, feedback := range cfg.Feedback {
		if strings.TrimSpace(feedback) == "" {
			continue
		}
		if err := appendTrainFeedback(ctx, threads, cfg.Agent, feedback, window); err != nil {
			return nil, err
		}
	}
	icfg := improve.Config{
		Agent:       cfg.Agent,
		Assets:      assetStore,
		Threads:     threads,
		RunID:       cfg.RunID,
		Window:      window,
		PromptAsset: cfg.AssetName,
		AssetRefs:   []assets.Ref{{Kind: cfg.AssetKind, Name: cfg.AssetName}},
		Publish:     cfg.Publish,
		Promote:     cfg.Promote,
		Label:       cfg.Label,
		Provenance:  improveCLIProvenance(),
		Optimizers: []improve.Optimizer{
			improve.PromptRewriter{Asset: assets.Ref{Kind: cfg.AssetKind, Name: cfg.AssetName}},
			improve.ToolDescriber{},
			improve.SkillDistiller{},
			improve.FewShotSelector{Asset: assets.Ref{Kind: cfg.AssetKind, Name: cfg.AssetName}},
		},
	}
	if cfg.DatasetPath != "" || cfg.TargetCommand != "" {
		if cfg.DatasetPath == "" || cfg.TargetCommand == "" {
			return nil, errors.New("--dataset and --target must be supplied together")
		}
		if !strings.Contains(cfg.TargetCommand, "{asset_file}") {
			return nil, errors.New("--target must contain {asset_file} so the candidate asset is actually evaluated")
		}
		ds, err := evals.LoadDataset(cfg.DatasetPath)
		if err != nil {
			return nil, err
		}
		evaluators, err := improveEvaluators(cfg)
		if err != nil {
			return nil, err
		}
		tmp, err := os.MkdirTemp("", "threads3-improve-")
		if err != nil {
			return nil, err
		}
		defer os.RemoveAll(tmp)
		icfg.Dataset = &ds
		icfg.Evaluators = evaluators
		targetAssets, err := parseTargetAssets(cfg.TargetAssets, assets.Ref{Kind: cfg.AssetKind, Name: cfg.AssetName})
		if err != nil {
			return nil, err
		}
		icfg.TargetAssets = targetAssets
		targetFor := func(_ context.Context, c improve.Candidate, content []byte) (evals.Target, error) {
			return commandTargetWithAsset(cfg.TargetCommand, tmp, c, content)
		}
		icfg.BaselineTargetFor = targetFor
		icfg.CandidateTarget = targetFor
		icfg.Gate = evals.Gate{MinScore: cfg.MinScore, MaxRegressions: 0, MaxCostUSD: cfg.MaxCostUSD, MaxLatencyMS: cfg.MaxLatencyMS}
	}
	return improve.Improve(ctx, icfg)
}

func improveCLIProvenance() map[string]string {
	who := "cli"
	if u, err := user.Current(); err == nil && strings.TrimSpace(u.Username) != "" {
		who = "cli:" + u.Username
	}
	return map[string]string{"improve.cli": "threads3 improve", "improve.approved_by": who}
}

func writeImproveReport(stdout io.Writer, output string, report *improve.Report) error {
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	if output != "" {
		if err := writePrivateFileAtomic(resolveSymlinkPath(output), append(data, '\n')); err != nil {
			return err
		}
	}
	counts := map[string]int{}
	for _, c := range report.Candidates {
		counts[c.Status]++
	}
	fmt.Fprintf(stdout, "improve %s: signals %d clusters %d candidates %d", report.Agent, len(report.Signals), len(report.Clusters), len(report.Candidates))
	for _, status := range []string{"published", "passed", "proposed", "rejected", "failed"} {
		if counts[status] != 0 {
			fmt.Fprintf(stdout, " %s %d", status, counts[status])
		}
	}
	fmt.Fprintln(stdout)
	for _, c := range report.Candidates {
		fmt.Fprintf(stdout, "%s %s/%s: %s\n", c.Status, c.Candidate.Asset.Kind, c.Candidate.Asset.Name, c.Candidate.Reason)
		for _, op := range c.Candidate.Patch.Operations {
			detail := op.Text
			if detail == "" {
				detail = op.Find
			}
			detail = strings.Join(strings.Fields(detail), " ")
			runes := []rune(detail)
			if len(runes) > 160 {
				detail = string(runes[:160]) + "…"
			}
			if op.Section != "" {
				fmt.Fprintf(stdout, "  - %s [%s] %s\n", op.Op, op.Section, detail)
			} else {
				fmt.Fprintf(stdout, "  - %s %s\n", op.Op, detail)
			}
		}
	}
	return nil
}

func resolveSymlinkPath(path string) string {
	for range 255 {
		if resolved, err := filepath.EvalSymlinks(path); err == nil {
			return resolved
		}
		st, err := os.Lstat(path)
		if err != nil || st.Mode()&os.ModeSymlink == 0 {
			return resolveMissingPath(path)
		}
		target, err := os.Readlink(path)
		if err != nil {
			return path
		}
		if !filepath.IsAbs(target) {
			dir, _ := splitPathRaw(path)
			if resolvedDir, err := filepath.EvalSymlinks(dir); err == nil {
				dir = resolvedDir
			}
			target = joinPathRaw(dir, target)
		}
		path = target
	}
	return path
}

func resolveMissingPath(path string) string {
	dir, base := splitPathRaw(path)
	if base == "" || base == "." {
		return path
	}
	if resolvedDir, err := filepath.EvalSymlinks(dir); err == nil {
		return filepath.Join(resolvedDir, base)
	}
	return path
}

func splitPathRaw(path string) (dir, base string) {
	idx := -1
	for i := len(path) - 1; i >= 0; i-- {
		if os.IsPathSeparator(path[i]) {
			idx = i
			break
		}
	}
	if idx < 0 {
		return ".", path
	}
	if idx == len(filepath.VolumeName(path)) {
		return path[:idx+1], path[idx+1:]
	}
	return path[:idx], path[idx+1:]
}

func joinPathRaw(dir, elem string) string {
	if dir == "" || dir == "." {
		return elem
	}
	if os.IsPathSeparator(dir[len(dir)-1]) {
		return dir + elem
	}
	return dir + string(os.PathSeparator) + elem
}

func hasDirectorySuffix(path string) bool {
	if path == "" {
		return false
	}
	if os.IsPathSeparator(path[len(path)-1]) {
		return true
	}
	return len(path) >= 2 && path[len(path)-1] == '.' && os.IsPathSeparator(path[len(path)-2])
}

func writePrivateFileAtomic(path string, data []byte) error {
	if hasDirectorySuffix(path) {
		return fmt.Errorf("output path %q is not a file", path)
	}
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, "."+filepath.Base(path)+"-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	keep := false
	defer func() {
		if !keep {
			_ = os.Remove(tmp)
		}
	}()
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	keep = true
	return nil
}

func runTrain(ctx context.Context, args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("train", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	storeDir := fs.String("store", "", "JSONL thread store directory")
	assetsDir := fs.String("assets", "", "git asset store directory")
	agentName := fs.String("agent", "", "agent name")
	assetName := fs.String("asset-name", "", "primary asset name (default <agent>/system)")
	sinceFlag := fs.String("since", "720h", "evidence window")
	datasetPath := fs.String("dataset", "", "regression dataset JSONL")
	targetCommand := fs.String("target", "", "trusted target command; use {asset_file}")
	evaluatorNames := fs.String("evaluators", "exact_match", "comma-separated evaluators")
	iterations := fs.Int("iterations", 1, "training iterations")
	runIDBase := fs.String("run-id", "", "stable durable run id prefix for resume")
	var feedback stringListFlag
	fs.Var(&feedback, "feedback", "high-weight human feedback (repeatable)")
	publish := fs.Bool("publish", false, "label passing candidates as candidate")
	output := fs.String("output", "", "write final JSON report to this file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *iterations < 1 {
		return errors.New("train --iterations must be positive")
	}
	interactive := false
	if st, err := os.Stdin.Stat(); err == nil && st.Mode()&os.ModeCharDevice != 0 {
		interactive = true
	}
	reader := bufio.NewReader(os.Stdin)
	var last *improve.Report
	for i := 0; i < *iterations; i++ {
		feedbackForRun := []string(nil)
		if i == 0 {
			feedbackForRun = append(feedbackForRun, feedback...)
		}
		if interactive {
			fmt.Fprintf(stdout, "iteration %d feedback (empty to skip): ", i+1)
			line, _ := reader.ReadString('\n')
			if strings.TrimSpace(line) != "" {
				feedbackForRun = append(feedbackForRun, strings.TrimSpace(line))
			}
		}
		runID := ""
		if *runIDBase != "" {
			runID = fmt.Sprintf("%s-%d", *runIDBase, i)
		}
		report, err := executeImprove(ctx, improveCLIConfig{
			StoreDir: *storeDir, AssetsDir: *assetsDir, Agent: *agentName, AssetKind: "prompt", AssetName: *assetName,
			Since: *sinceFlag, RunID: runID, DatasetPath: *datasetPath, TargetCommand: *targetCommand, EvaluatorNames: *evaluatorNames,
			Publish: *publish, Feedback: feedbackForRun, Iterations: *iterations,
		})
		if err != nil {
			return err
		}
		last = report
		if interactive && i+1 < *iterations {
			if err := writeImproveReport(stdout, "", report); err != nil {
				return err
			}
		}
	}
	return writeImproveReport(stdout, *output, last)
}

func runImproveRollback(ctx context.Context, args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("improve rollback", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	assetsDir := fs.String("assets", "", "git asset store directory")
	kind := fs.String("kind", "", "asset kind")
	name := fs.String("name", "", "asset name")
	label := fs.String("label", "prod", "label to roll back")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *kind == "" || *name == "" {
		return errors.New("improve rollback requires --kind and --name")
	}
	store, err := openImproveAssetStore(*assetsDir)
	if err != nil {
		return err
	}
	ref, err := improve.Rollback(ctx, store, *kind, *name, *label)
	if err != nil {
		return err
	}
	fmt.Fprintf(stdout, "%s %s/%s -> %s\n", *label, *kind, *name, ref.Version)
	return nil
}

func openImproveLogStore(dir string) (log.Store, error) {
	if dir == "" {
		base := configdir.Dir()
		if base == "" {
			return nil, errors.New("cannot resolve config directory; pass --store")
		}
		dir = filepath.Join(base, "devlogs")
	}
	return log.NewJSONL(dir), nil
}

func openImproveAssetStore(dir string) (*assets.GitStore, error) {
	if dir == "" {
		base := configdir.Dir()
		if base == "" {
			return nil, errors.New("cannot resolve config directory; pass --assets")
		}
		dir = filepath.Join(base, "assets")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	store, err := assets.NewGitStore(dir)
	if err == nil {
		if err := ensureImproveGitIdentity(dir); err != nil {
			return nil, err
		}
		return store, nil
	}
	if _, statErr := os.Stat(filepath.Join(dir, ".git")); statErr == nil {
		return nil, err
	}
	entries, readErr := os.ReadDir(dir)
	if readErr != nil {
		return nil, readErr
	}
	if len(entries) != 0 {
		return nil, err
	}
	cmd := exec.Command("git", "init")
	cmd.Dir = dir
	if out, initErr := cmd.CombinedOutput(); initErr != nil {
		return nil, fmt.Errorf("init asset repository: %v: %s", initErr, strings.TrimSpace(string(out)))
	}
	if err := ensureImproveGitIdentity(dir); err != nil {
		return nil, err
	}
	return assets.NewGitStore(dir)
}

func ensureImproveGitIdentity(dir string) error {
	if gitConfigValue(dir, "user.name") != "" && gitConfigValue(dir, "user.email") != "" {
		return nil
	}
	settings := [][2]string{{"user.name", "threads3 improve"}, {"user.email", "improve@threads3.local"}}
	for _, setting := range settings {
		if gitConfigValue(dir, setting[0]) != "" {
			continue
		}
		cmd := exec.Command("git", "config", "--local", setting[0], setting[1])
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("configure asset git %s: %v: %s", setting[0], err, strings.TrimSpace(string(out)))
		}
	}
	return nil
}

func gitConfigValue(dir, key string) string {
	cmd := exec.Command("git", "config", "--get", key)
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

func appendTrainFeedback(ctx context.Context, store log.Store, agent, feedback string, window time.Duration) error {
	id := "train/" + trainIDSegment(agent)
	h, err := store.Open(ctx, id, log.ReadWrite)
	if errors.Is(err, log.ErrNotFound) {
		h, err = store.Create(ctx, log.Header{ID: id, Meta: map[string]string{"agent": agent, "improve": "train"}})
	}
	if err != nil {
		return err
	}
	defer h.Close()
	entries, err := log.All(ctx, h)
	if err != nil {
		return err
	}
	cutoff := time.Time{}
	if window > 0 {
		cutoff = time.Now().Add(-window)
	}
	for _, e := range entries {
		if !improve.SignalEntry.Is(e) {
			continue
		}
		signal, err := improve.SignalEntry.Decode(e)
		if err == nil && signal.Kind == improve.SignalTrainFeedback && signal.Text == feedback && (cutoff.IsZero() || !signal.Time.Before(cutoff)) {
			return nil
		}
	}
	return improve.AppendSignal(ctx, h, improve.Signal{Kind: improve.SignalTrainFeedback, Text: feedback, Weight: 5})
}

func trainIDSegment(agent string) string {
	var b strings.Builder
	lastDash := false
	for _, r := range strings.ToLower(agent) {
		ok := r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '_' || r == '-'
		if ok {
			b.WriteRune(r)
			lastDash = false
		} else if !lastDash {
			b.WriteByte('-')
			lastDash = true
		}
		if b.Len() >= 48 {
			break
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "agent"
	}
	return out
}

func parseSinceWindow(s string) (time.Duration, error) {
	if strings.TrimSpace(s) == "" {
		return 0, nil
	}
	if strings.HasSuffix(s, "d") {
		n, err := strconv.Atoi(strings.TrimSuffix(s, "d"))
		if err != nil || n < 0 {
			return 0, fmt.Errorf("invalid day window %q", s)
		}
		return time.Duration(n) * 24 * time.Hour, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("invalid --since: %w", err)
	}
	return d, nil
}

func parseTargetAssets(value string, primary assets.Ref) ([]assets.Ref, error) {
	if strings.TrimSpace(value) == "" {
		return []assets.Ref{{Kind: primary.Kind, Name: primary.Name}}, nil
	}
	if strings.EqualFold(strings.TrimSpace(value), "all") {
		return nil, nil
	}
	var out []assets.Ref
	for _, part := range strings.Split(value, ",") {
		part = strings.TrimSpace(part)
		pieces := strings.SplitN(part, "/", 2)
		if len(pieces) != 2 || pieces[0] == "" || pieces[1] == "" {
			return nil, fmt.Errorf("invalid --target-assets entry %q", part)
		}
		out = append(out, assets.Ref{Kind: pieces[0], Name: pieces[1]})
	}
	return out, nil
}

func commandTargetWithAsset(command, dir string, c improve.Candidate, content []byte) (evals.Target, error) {
	f, err := os.CreateTemp(dir, "asset-*")
	if err != nil {
		return nil, err
	}
	if _, err := f.Write(content); err != nil {
		_ = f.Close()
		return nil, err
	}
	if err := f.Close(); err != nil {
		return nil, err
	}
	replacer := strings.NewReplacer(
		"{asset_file}", quotePathForCommand(f.Name()),
		"{asset_kind}", quotePathForCommand(c.Asset.Kind),
		"{asset_name}", quotePathForCommand(c.Asset.Name),
	)
	return evals.CommandTarget(replacer.Replace(command)), nil
}

func quotePathForCommand(path string) string {
	if runtime.GOOS == "windows" {
		return `"` + strings.ReplaceAll(path, `"`, `\"`) + `"`
	}
	return "'" + strings.ReplaceAll(path, `'`, `'\''`) + "'"
}

func improveEvaluators(cfg improveCLIConfig) ([]evals.Evaluator, error) {
	var out []evals.Evaluator
	for _, name := range strings.Split(cfg.EvaluatorNames, ",") {
		switch strings.ToLower(strings.TrimSpace(name)) {
		case "exact_match":
			out = append(out, evals.ExactMatch())
		case "json_schema":
			out = append(out, evals.ExpectedJSONSchema())
		case "trajectory":
			out = append(out, evals.Trajectory(evals.Subset))
		case "trajectory_exact":
			out = append(out, evals.Trajectory(evals.TrajectoryExact))
		case "tool_accuracy":
			out = append(out, evals.ToolAccuracy())
		case "":
		default:
			return nil, fmt.Errorf("unknown evaluator %q", name)
		}
	}
	if cfg.MaxCostUSD != 0 {
		out = append(out, evals.Cost(cfg.MaxCostUSD))
	}
	if cfg.MaxLatencyMS != 0 {
		out = append(out, evals.Latency(time.Duration(cfg.MaxLatencyMS)*time.Millisecond))
	}
	if len(out) == 0 {
		return nil, errors.New("no evaluators")
	}
	return out, nil
}
