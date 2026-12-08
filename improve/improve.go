package improve

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/threads3/threads3/assets"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/evals"
	"github.com/threads3/threads3/log"
)

// TargetFactory builds the candidate evaluation target. content is the
// patched bytes of Candidate.Asset; hosts decide how those bytes are wired
// into the target agent. The factory must not publish or mutate production
// state.
type TargetFactory func(ctx context.Context, c Candidate, content []byte) (evals.Target, error)

// Config configures one durable improvement run.
type Config struct {
	Agent string
	// Assets is the content-addressed asset store. Required when candidates
	// are evaluated or published.
	Assets assets.Store
	// Threads is scanned for feedback and failure evidence. Required.
	Threads log.Store
	// RunStore stores the improvement workflow itself; nil uses Threads.
	RunStore log.Store
	// RunID makes interruption/resume explicit. Empty generates a fresh id.
	RunID string
	// Window selects evidence newer than the durable run start. Zero scans all time.
	Window time.Duration
	// AssetRefs are additional assets optimizers may inspect. Custom optimizers
	// must list every pre-existing asset they may patch so stale writes are detected.
	AssetRefs []assets.Ref
	// ToolAssets maps tool names to tool_desc asset names for attribution.
	ToolAssets map[string]string
	// PromptAsset overrides the default <agent>/system attribution target.
	PromptAsset string
	// Optimizers defaults to the four built-in optimizers.
	Optimizers []Optimizer

	// Evaluation is optional. Without a complete dataset/evaluator/target
	// triple the run produces proposals only and never publishes production.
	Dataset         *evals.Dataset
	Evaluators      []evals.Evaluator
	EvalConcurrency int
	EvalRepeats     int
	BaselineTarget  evals.Target
	// BaselineTargetFor builds a candidate-specific baseline from the exact
	// unpatched base bytes. When set it takes precedence over BaselineTarget;
	// use it when one command wires whichever asset the candidate modifies.
	BaselineTargetFor TargetFactory
	CandidateTarget   TargetFactory
	// TargetAssets lists the kind/name pairs CandidateTarget can wire correctly.
	// Empty means the factory accepts every candidate asset. Candidates outside
	// the list remain proposals and are never published by this run.
	TargetAssets []assets.Ref
	Baseline     *evals.Experiment
	Gate         evals.Gate

	// Publish moves the candidate label after a passing gate. Promote instead
	// moves prod directly; both are refused without a baseline regression comparison.
	Publish       bool
	Promote       bool
	Label         string
	AllowedKinds  []string
	Provenance    map[string]string
	MaxCandidates int
	// MaxSignals caps collected signals (default 1000, negative unlimited).
	MaxSignals int
	// MaxTrajectoryEntries caps retained entries per signal thread (default 200, negative unlimited).
	MaxTrajectoryEntries int
}

// CandidateReport records one candidate's evaluation and publication state.
type CandidateReport struct {
	Candidate  Candidate         `json:"candidate"`
	Status     string            `json:"status"`
	Problems   []string          `json:"problems,omitempty"`
	Experiment *evals.Experiment `json:"experiment,omitempty"`
	Comparison *evals.Comparison `json:"comparison,omitempty"`
	Published  assets.Ref        `json:"published,omitempty"`
	Error      string            `json:"error,omitempty"`
}

// Report is the serializable result of a durable improvement run.
type Report struct {
	Thread     string            `json:"thread"`
	Agent      string            `json:"agent"`
	StartedAt  time.Time         `json:"started_at"`
	FinishedAt time.Time         `json:"finished_at"`
	Signals    []Signal          `json:"signals"`
	Clusters   []IssueCluster    `json:"clusters"`
	Candidates []CandidateReport `json:"candidates"`
	Problems   []string          `json:"problems,omitempty"`
}

// Improve runs one self-improvement iteration as a durable execution.
func Improve(ctx context.Context, cfg Config) (*Report, error) {
	if strings.TrimSpace(cfg.Agent) == "" {
		return nil, errors.New("improve: agent is required")
	}
	if cfg.Threads == nil {
		return nil, errors.New("improve: nil thread store")
	}
	runStore := cfg.RunStore
	if runStore == nil {
		runStore = cfg.Threads
	}
	thread := cfg.RunID
	if thread == "" {
		thread = fmt.Sprintf("improve/%s/%d", sanitizeName(cfg.Agent), time.Now().UnixNano())
	}
	if len(cfg.Optimizers) == 0 {
		prompt := cfg.PromptAsset
		if prompt == "" {
			prompt = DefaultPromptName(cfg.Agent)
		}
		promptRef := assets.Ref{Kind: "prompt", Name: prompt}
		cfg.Optimizers = []Optimizer{
			PromptRewriter{Asset: promptRef},
			ToolDescriber{Tools: cfg.ToolAssets},
			SkillDistiller{},
			FewShotSelector{Asset: promptRef},
		}
	}
	res, err := durable.Run(ctx, runStore, thread, func(c durable.Ctx) (Report, error) {
		return runImprovement(c, cfg)
	}, durable.WithMultitask(durable.MultitaskEnqueue))
	if err != nil {
		return nil, err
	}
	if res.Status != durable.StatusDone {
		return nil, fmt.Errorf("improve: run %s did not finish: %s", res.Thread, res.Status)
	}
	res.Out.Thread = res.Thread
	return &res.Out, nil
}

type collectOutcome struct {
	Signals      []Signal
	Trajectories map[string][]log.Entry
}

func capEvidence(in collectOutcome, maxSignals, maxEntries int) collectOutcome {
	if maxSignals == 0 {
		maxSignals = 1000
	}
	if maxEntries == 0 {
		maxEntries = 200
	}
	if maxSignals >= 0 && len(in.Signals) > maxSignals {
		in.Signals = append([]Signal(nil), in.Signals[len(in.Signals)-maxSignals:]...)
	}
	keepThreads := map[string]bool{}
	for _, signal := range in.Signals {
		keepThreads[signal.Thread] = true
	}
	for thread := range in.Trajectories {
		if !keepThreads[thread] {
			delete(in.Trajectories, thread)
		}
	}
	if maxEntries >= 0 {
		for thread, entries := range in.Trajectories {
			if len(entries) > maxEntries {
				in.Trajectories[thread] = append([]log.Entry(nil), entries[len(entries)-maxEntries:]...)
			}
		}
	}
	return in
}

type proposalOutcome struct {
	Candidates []Candidate
	Errors     []string
}

type evalOutcome struct {
	Experiment evals.Experiment
	Error      string
}

type publishOutcome struct {
	Ref   assets.Ref
	Error string
}

func runImprovement(c durable.Ctx, cfg Config) (Report, error) {
	started, err := durable.Now(c)
	if err != nil {
		return Report{}, err
	}
	collected, err := durable.Step(c, "collect", func(ctx context.Context) (collectOutcome, error) {
		since := time.Time{}
		if cfg.Window > 0 {
			since = started.Add(-cfg.Window)
		}
		signals, trajectories, err := Collect(ctx, cfg.Threads, cfg.Agent, since)
		if err != nil {
			return collectOutcome{}, durable.System(err)
		}
		return capEvidence(collectOutcome{Signals: signals, Trajectories: trajectories}, cfg.MaxSignals, cfg.MaxTrajectoryEntries), nil
	})
	if err != nil {
		return Report{}, err
	}
	clusters := Attribute(cfg.Agent, collected.Signals, cfg.PromptAsset, cfg.ToolAssets)
	assetSnapshot, err := durable.Step(c, "assets", func(ctx context.Context) (map[string]assets.Asset, error) {
		assets, err := snapshotAssets(ctx, cfg.Assets, cfg.Agent, append(cfg.AssetRefs, optimizerAssetRefs(cfg.Optimizers)...), clusters)
		if err != nil {
			return nil, durable.System(err)
		}
		return assets, nil
	})
	if err != nil {
		return Report{}, err
	}
	input := ProposeInput{Agent: cfg.Agent, Signals: collected.Signals, Clusters: clusters, Trajectories: collected.Trajectories, Assets: assetSnapshot}
	proposals := make([]Candidate, 0)
	var proposalErrors []string
	for i, optimizer := range cfg.Optimizers {
		i, optimizer := i, optimizer
		out, err := durable.Step(c, fmt.Sprintf("propose-%d", i), func(ctx context.Context) (proposalOutcome, error) {
			cs, err := optimizer.Propose(ctx, input)
			if err != nil {
				return proposalOutcome{Errors: []string{optimizer.Name() + ": " + err.Error()}}, nil
			}
			return proposalOutcome{Candidates: cs}, nil
		})
		if err != nil {
			return Report{}, err
		}
		proposals = append(proposals, out.Candidates...)
		proposalErrors = append(proposalErrors, out.Errors...)
	}
	proposals = mergeCandidatesByAsset(proposals)
	sort.SliceStable(proposals, func(i, j int) bool {
		if proposals[i].Optimizer != proposals[j].Optimizer {
			return proposals[i].Optimizer < proposals[j].Optimizer
		}
		return AssetKey(proposals[i].Asset.Kind, proposals[i].Asset.Name) < AssetKey(proposals[j].Asset.Kind, proposals[j].Asset.Name)
	})
	if cfg.MaxCandidates > 0 && len(proposals) > cfg.MaxCandidates {
		proposals = proposals[:cfg.MaxCandidates]
	}

	report := Report{Agent: cfg.Agent, StartedAt: started, Signals: collected.Signals, Clusters: clusters, Problems: uniqueStrings(proposalErrors)}
	canEvaluate := evaluationReady(cfg)
	var baseline *evalOutcome
	if canEvaluate && cfg.BaselineTargetFor == nil && cfg.Baseline == nil {
		b, err := durable.Step(c, "baseline", func(ctx context.Context) (evalOutcome, error) {
			out, sysErr := runEval(ctx, cfg, cfg.BaselineTarget)
			if sysErr != nil {
				return evalOutcome{}, durable.System(sysErr)
			}
			return out, nil
		})
		if err != nil {
			return Report{}, err
		}
		baseline = &b
	} else if cfg.Baseline != nil {
		baseline = &evalOutcome{Experiment: *cfg.Baseline}
	}

	for i, candidate := range proposals {
		cr := CandidateReport{Candidate: candidate, Status: "proposed"}
		if err := candidate.Patch.Validate(); err != nil {
			cr.Status = "rejected"
			cr.Problems = append(cr.Problems, err.Error())
			report.Candidates = append(report.Candidates, cr)
			continue
		}
		if !canEvaluate {
			if cfg.Publish || cfg.Promote {
				cr.Problems = append(cr.Problems, "publication requires a complete regression evaluation")
			}
			report.Candidates = append(report.Candidates, cr)
			continue
		}
		if baseline != nil && baseline.Error != "" {
			cr.Status = "rejected"
			cr.Problems = append(cr.Problems, "baseline evaluation failed: "+baseline.Error)
			report.Candidates = append(report.Candidates, cr)
			continue
		}
		if !targetAssetAllowed(cfg.TargetAssets, candidate.Asset) {
			cr.Problems = append(cr.Problems, "evaluation target does not wire this asset; candidate remains proposal-only")
			report.Candidates = append(report.Candidates, cr)
			continue
		}
		outcome, evalErr := durable.Step(c, fmt.Sprintf("candidate-%d", i), func(ctx context.Context) (candidateEvalOutcome, error) {
			outcome, err := evaluateCandidate(ctx, cfg, candidate, assetSnapshot)
			if err != nil {
				return candidateEvalOutcome{}, durable.System(err)
			}
			return outcome, nil
		})
		if evalErr != nil {
			return Report{}, evalErr
		}
		if outcome.Error != "" {
			cr.Status = "failed"
			cr.Error = outcome.Error
			report.Candidates = append(report.Candidates, cr)
			continue
		}
		cr.Candidate = outcome.Candidate
		candidateBaseline := baseline
		if outcome.HasBaseline {
			candidateBaseline = &outcome.Baseline
		}
		if candidateBaseline == nil || candidateBaseline.Error != "" {
			cr.Status = "rejected"
			msg := "missing baseline evaluation"
			if candidateBaseline != nil && candidateBaseline.Error != "" {
				msg = "baseline evaluation failed: " + candidateBaseline.Error
			}
			cr.Problems = append(cr.Problems, msg)
			report.Candidates = append(report.Candidates, cr)
			continue
		}
		exp := outcome.Eval.Experiment
		cr.Experiment = &exp
		cmp := evals.Compare(candidateBaseline.Experiment, exp)
		cr.Comparison = &cmp
		problems := gateProblems(exp, cfg.Gate, &candidateBaseline.Experiment)
		cr.Problems = append(cr.Problems, problems...)
		if len(problems) != 0 {
			cr.Status = "rejected"
			report.Candidates = append(report.Candidates, cr)
			continue
		}
		cr.Status = "passed"
		if cfg.Publish || cfg.Promote {
			pub, err := durable.Step(c, fmt.Sprintf("publish-%d", i), func(ctx context.Context) (publishOutcome, error) {
				label := cfg.Label
				if cfg.Promote {
					label = "prod"
				} else if label == "" {
					label = "candidate"
				}
				provenance := map[string]string{}
				for k, v := range cfg.Provenance {
					provenance[k] = v
				}
				provenance["improve.experiment"] = exp.ID
				provenance["improve.baseline_experiment"] = candidateBaseline.Experiment.ID
				ref, err := PublishCandidate(ctx, cfg.Assets, outcome.Candidate, label, cfg.AllowedKinds, provenance)
				if err != nil {
					if isStoreError(err) {
						return publishOutcome{}, durable.System(err)
					}
					return publishOutcome{Error: err.Error()}, nil
				}
				return publishOutcome{Ref: ref}, nil
			})
			if err != nil {
				return Report{}, err
			}
			if pub.Error != "" {
				cr.Status = "failed"
				cr.Error = pub.Error
			} else {
				cr.Status = "published"
				cr.Published = pub.Ref
			}
		}
		report.Candidates = append(report.Candidates, cr)
	}
	finished, err := durable.Now(c)
	if err != nil {
		return Report{}, err
	}
	report.FinishedAt = finished
	return report, nil
}

type candidateEvalOutcome struct {
	Candidate   Candidate
	Baseline    evalOutcome
	HasBaseline bool
	Eval        evalOutcome
	Error       string
}

func evaluateCandidate(ctx context.Context, cfg Config, candidate Candidate, snapshot map[string]assets.Asset) (candidateEvalOutcome, error) {
	candidate, err := ResolveCandidate(ctx, cfg.Assets, candidate)
	if err != nil {
		return candidateEvalOutcome{Candidate: candidate, Error: err.Error()}, storeFailure(err)
	}
	key := AssetKey(candidate.Asset.Kind, candidate.Asset.Name)
	snap, existed := snapshot[key]
	if existed && candidate.BaseMissing {
		return candidateEvalOutcome{Candidate: candidate, Error: "asset disappeared during improvement run"}, nil
	}
	if !existed && !candidate.BaseMissing {
		return candidateEvalOutcome{Candidate: candidate, Error: "asset appeared during improvement run"}, nil
	}
	if existed && snap.Ref() != candidate.Base {
		return candidateEvalOutcome{Candidate: candidate, Error: "asset changed during improvement run"}, nil
	}
	base, patched, err := ApplyCandidate(ctx, cfg.Assets, candidate)
	if err != nil {
		return candidateEvalOutcome{Candidate: candidate, Error: err.Error()}, storeFailure(err)
	}
	out := candidateEvalOutcome{Candidate: candidate}
	if cfg.BaselineTargetFor != nil {
		baselineTarget, err := cfg.BaselineTargetFor(ctx, candidate, append([]byte(nil), base.Data...))
		if err != nil {
			out.Error = err.Error()
			return out, nil
		}
		baselineEval, sysErr := runEval(ctx, cfg, baselineTarget)
		if sysErr != nil {
			return out, sysErr
		}
		out.Baseline = baselineEval
		out.HasBaseline = true
	}
	target, err := cfg.CandidateTarget(ctx, candidate, patched)
	if err != nil {
		out.Error = err.Error()
		return out, nil
	}
	evaluation, sysErr := runEval(ctx, cfg, target)
	if sysErr != nil {
		return out, sysErr
	}
	out.Eval = evaluation
	return out, nil
}

func storeFailure(err error) error {
	if isStoreError(err) {
		return err
	}
	return nil
}

func runEval(ctx context.Context, cfg Config, target evals.Target) (evalOutcome, error) {
	if target == nil {
		return evalOutcome{Error: "nil evaluation target"}, nil
	}
	exp, err := evals.Run(ctx, evals.Config{
		Dataset:     *cfg.Dataset,
		Target:      target,
		Evaluators:  cfg.Evaluators,
		Concurrency: cfg.EvalConcurrency,
		Repeats:     cfg.EvalRepeats,
		Metadata:    map[string]string{"improve.agent": cfg.Agent},
	})
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return evalOutcome{}, err
		}
		return evalOutcome{Error: err.Error()}, nil
	}
	return evalOutcome{Experiment: exp}, nil
}

func mergeCandidatesByAsset(in []Candidate) []Candidate {
	keys := map[string]bool{}
	for _, c := range in {
		keys[AssetKey(c.Asset.Kind, c.Asset.Name)] = true
	}
	orderedKeys := make([]string, 0, len(keys))
	for key := range keys {
		orderedKeys = append(orderedKeys, key)
	}
	sort.Strings(orderedKeys)
	out := make([]Candidate, 0, len(orderedKeys))
	for _, key := range orderedKeys {
		var group []Candidate
		for _, c := range in {
			if AssetKey(c.Asset.Kind, c.Asset.Name) == key {
				group = append(group, c)
			}
		}
		sort.SliceStable(group, func(i, j int) bool {
			if group[i].Optimizer != group[j].Optimizer {
				return group[i].Optimizer < group[j].Optimizer
			}
			return group[i].Reason < group[j].Reason
		})
		merged := group[0]
		merged.Asset.Version = ""
		merged.Asset.Digest = ""
		var optimizers, reasons, signals []string
		var operations []assets.PatchOperation
		for _, c := range group {
			optimizers = uniqueStrings(append(optimizers, c.Optimizer))
			reasons = uniqueStrings(append(reasons, c.Reason))
			signals = uniqueStrings(append(signals, c.Signals...))
			operations = append(operations, c.Patch.Operations...)
		}
		merged.Optimizer = strings.Join(optimizers, "+")
		merged.Reason = strings.Join(reasons, "; ")
		merged.Signals = signals
		merged.Patch.Operations = operations
		out = append(out, merged)
	}
	return out
}

func targetAssetAllowed(allowed []assets.Ref, ref assets.Ref) bool {
	if len(allowed) == 0 {
		return true
	}
	for _, candidate := range allowed {
		if candidate.Kind == ref.Kind && candidate.Name == ref.Name {
			return true
		}
	}
	return false
}

func evaluationReady(cfg Config) bool {
	return cfg.Dataset != nil && len(cfg.Dataset.Cases) != 0 && len(cfg.Evaluators) != 0 && (cfg.BaselineTarget != nil || cfg.BaselineTargetFor != nil) && cfg.CandidateTarget != nil && cfg.Assets != nil
}

func gateProblems(exp evals.Experiment, gate evals.Gate, baseline *evals.Experiment) []string {
	var problems []string
	if baseline == nil {
		problems = append(problems, "missing baseline experiment")
	} else {
		if baseline.Summary.Errors != 0 {
			problems = append(problems, fmt.Sprintf("%d baseline target errors", baseline.Summary.Errors))
		}
		if err := evals.CheckGate(exp, gate, baseline); err != nil {
			problems = append(problems, err.Error())
		}
		cmp := evals.Compare(*baseline, exp)
		if len(cmp.Regressed) != 0 {
			problems = append(problems, fmt.Sprintf("%d case regressions", len(cmp.Regressed)))
		}
		if len(cmp.Missing) != 0 {
			problems = append(problems, fmt.Sprintf("%d baseline cases missing", len(cmp.Missing)))
		}
	}
	return uniqueStrings(problems)
}

func uniqueStrings(in []string) []string {
	seen := map[string]bool{}
	out := make([]string, 0, len(in))
	for _, s := range in {
		if s != "" && !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

func optimizerAssetRefs(optimizers []Optimizer) []assets.Ref {
	var out []assets.Ref
	for _, optimizer := range optimizers {
		switch o := optimizer.(type) {
		case PromptRewriter:
			if o.Asset.Kind != "" && o.Asset.Name != "" {
				out = append(out, assets.Ref{Kind: o.Asset.Kind, Name: o.Asset.Name})
			}
		case FewShotSelector:
			if o.Asset.Kind != "" && o.Asset.Name != "" {
				out = append(out, assets.Ref{Kind: o.Asset.Kind, Name: o.Asset.Name})
			}
		case ToolDescriber:
			for _, name := range o.Tools {
				if name != "" {
					out = append(out, assets.Ref{Kind: "tool_desc", Name: name})
				}
			}
		case SkillDistiller:
			if o.SkillName != "" {
				out = append(out, assets.Ref{Kind: "skill", Name: o.SkillName})
			}
		}
	}
	return out
}

func snapshotAssets(ctx context.Context, store assets.Store, agent string, refs []assets.Ref, clusters []IssueCluster) (map[string]assets.Asset, error) {
	if store == nil {
		return map[string]assets.Asset{}, nil
	}
	byKey := map[string]assets.Ref{}
	for _, ref := range refs {
		key := AssetKey(ref.Kind, ref.Name)
		current, ok := byKey[key]
		if !ok || (!pinnedRef(current) && pinnedRef(ref)) {
			byKey[key] = ref
		}
	}
	distilled := assets.Ref{Kind: "skill", Name: sanitizeName(agent) + "/skills/distilled"}
	key := AssetKey(distilled.Kind, distilled.Name)
	if _, ok := byKey[key]; !ok {
		byKey[key] = distilled
	}
	for _, cluster := range clusters {
		key := AssetKey(cluster.Target.Kind, cluster.Target.Name)
		if _, ok := byKey[key]; !ok {
			byKey[key] = cluster.Target
		}
	}
	out := map[string]assets.Asset{}
	for _, key := range sortedRefKeys(byKey) {
		a, err := store.Get(ctx, byKey[key])
		if err != nil {
			if errors.Is(err, assets.ErrNotFound) {
				continue
			}
			return nil, err
		}
		out[key] = a
	}
	return out, nil
}

func pinnedRef(ref assets.Ref) bool {
	return (ref.Version != "" && ref.Version != "latest") || ref.Digest != ""
}

func sortedRefKeys(m map[string]assets.Ref) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
