package improve_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/threads3/threads3/assets"
	"github.com/threads3/threads3/evals"
	"github.com/threads3/threads3/improve"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

func TestImprovePublishesPassingCandidate(t *testing.T) {
	ctx := context.Background()
	threads := log.NewMemory()
	h, err := threads.Create(ctx, log.Header{ID: "support-case", Meta: map[string]string{"agent": "support"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := improve.AppendSignal(ctx, h, improve.Signal{Kind: improve.SignalNegative, Text: "answer was not grounded", Weight: 2}); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	store := assets.NewMemoryStore()
	base, err := store.Put(ctx, assets.Asset{Kind: "prompt", Name: "support/system", Data: []byte("Answer carefully.\n")}, "base")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Label(ctx, base, "prod"); err != nil {
		t.Fatal(err)
	}
	ds := evals.Dataset{Cases: []evals.Case{{ID: "case-1", Input: "question", Expected: evals.Expectation{Text: "answer"}}}}
	target := evals.TargetFunc(func(context.Context, string) (string, error) { return "answer", nil })
	factoryCalls := 0
	report, err := improve.Improve(ctx, improve.Config{
		Agent:          "support",
		Assets:         store,
		Threads:        threads,
		RunID:          "improve/test",
		AssetRefs:      []assets.Ref{{Kind: "prompt", Name: "support/system"}},
		Optimizers:     []improve.Optimizer{improve.PromptRewriter{}},
		Dataset:        &ds,
		Evaluators:     []evals.Evaluator{evals.ExactMatch()},
		BaselineTarget: target,
		CandidateTarget: func(ctx context.Context, c improve.Candidate, content []byte) (evals.Target, error) {
			factoryCalls++
			if !strings.Contains(string(content), "Learned failure guidance") {
				t.Error("candidate content lacks patch")
			}
			return target, nil
		},
		Gate:    evals.Gate{MaxRegressions: 0},
		Publish: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if factoryCalls != 1 {
		t.Fatalf("factory calls %d", factoryCalls)
	}
	if len(report.Candidates) != 1 {
		t.Fatalf("candidates %+v", report.Candidates)
	}
	cr := report.Candidates[0]
	if cr.Status != "published" {
		t.Fatalf("status %s problems %v error %s", cr.Status, cr.Problems, cr.Error)
	}
	if cr.Published.Version == "" || cr.Published.Version == base.Version {
		t.Fatalf("published %+v base %+v", cr.Published, base)
	}
	resolved, err := store.ResolveLabel(ctx, "prompt", "support/system", "candidate")
	if err != nil {
		t.Fatal(err)
	}
	publishedAsset, err := store.Get(ctx, resolved)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"improve.optimizer", "improve.reason", "improve.signals", "improve.experiment", "improve.baseline_experiment"} {
		if publishedAsset.Metadata[key] == "" {
			t.Fatalf("missing provenance %s in %+v", key, publishedAsset.Metadata)
		}
	}
	if resolved != cr.Published {
		t.Fatalf("label %+v published %+v", resolved, cr.Published)
	}
	if cr.Published.Digest == "" || cr.Candidate.Base.Digest == "" {
		t.Fatalf("candidate not pinned: %+v", cr.Candidate)
	}
	again, err := improve.Improve(ctx, improve.Config{
		Agent: "support", Assets: store, Threads: threads, RunID: "improve/test",
		AssetRefs: []assets.Ref{{Kind: "prompt", Name: "support/system"}}, Optimizers: []improve.Optimizer{improve.PromptRewriter{}},
		Dataset: &ds, Evaluators: []evals.Evaluator{evals.ExactMatch()}, BaselineTarget: target,
		CandidateTarget: func(context.Context, improve.Candidate, []byte) (evals.Target, error) {
			factoryCalls++
			return target, nil
		},
		Gate: evals.Gate{MaxRegressions: 0}, Publish: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(again.Candidates) != 1 || again.Candidates[0].Status != "published" {
		t.Fatalf("replayed report %+v", again.Candidates)
	}
	if factoryCalls != 1 {
		t.Fatalf("durable replay reran candidate target factory %d times", factoryCalls)
	}
}

func TestImproveRegressionRejectsPublication(t *testing.T) {
	ctx := context.Background()
	threads := log.NewMemory()
	h, err := threads.Create(ctx, log.Header{ID: "case", Meta: map[string]string{"agent": "support"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := improve.AppendSignal(ctx, h, improve.Signal{Kind: improve.SignalNegative, Text: "bad"}); err != nil {
		t.Fatal(err)
	}
	_ = h.Close()
	store := assets.NewMemoryStore()
	if _, err := store.Put(ctx, assets.Asset{Kind: "prompt", Name: "support/system", Data: []byte("base")}, "base"); err != nil {
		t.Fatal(err)
	}
	ds := evals.Dataset{Cases: []evals.Case{{ID: "case", Input: "q", Expected: evals.Expectation{Text: "good"}}}}
	report, err := improve.Improve(ctx, improve.Config{
		Agent:          "support",
		Assets:         store,
		Threads:        threads,
		RunID:          "improve/rejects",
		Optimizers:     []improve.Optimizer{improve.PromptRewriter{}},
		Dataset:        &ds,
		Evaluators:     []evals.Evaluator{evals.ExactMatch()},
		BaselineTarget: evals.TargetFunc(func(context.Context, string) (string, error) { return "good", nil }),
		CandidateTarget: func(context.Context, improve.Candidate, []byte) (evals.Target, error) {
			return evals.TargetFunc(func(context.Context, string) (string, error) { return "bad", nil }), nil
		},
		Gate:    evals.Gate{MaxRegressions: 10},
		Publish: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Candidates) != 1 || report.Candidates[0].Status != "rejected" {
		t.Fatalf("report %+v", report.Candidates)
	}
	if _, err := store.ResolveLabel(ctx, "prompt", "support/system", "candidate"); err == nil {
		t.Fatal("rejected candidate was labeled")
	}
}

func TestImproveWithoutEvaluationNeverPublishes(t *testing.T) {
	ctx := context.Background()
	threads := log.NewMemory()
	h, err := threads.Create(ctx, log.Header{ID: "case", Meta: map[string]string{"agent": "support"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := improve.AppendSignal(ctx, h, improve.Signal{Kind: improve.SignalNegative, Text: "bad"}); err != nil {
		t.Fatal(err)
	}
	_ = h.Close()
	store := assets.NewMemoryStore()
	if _, err := store.Put(ctx, assets.Asset{Kind: "prompt", Name: "support/system", Data: []byte("base")}, "base"); err != nil {
		t.Fatal(err)
	}
	report, err := improve.Improve(ctx, improve.Config{
		Agent: "support", Assets: store, Threads: threads, RunID: "improve/proposal-only",
		Optimizers: []improve.Optimizer{improve.PromptRewriter{}}, Publish: true, Promote: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Candidates) != 1 || report.Candidates[0].Status != "proposed" {
		t.Fatalf("report %+v", report.Candidates)
	}
	if len(report.Candidates[0].Problems) == 0 {
		t.Fatal("missing publication problem")
	}
	if _, err := store.ResolveLabel(ctx, "prompt", "support/system", "prod"); err == nil {
		t.Fatal("proposal-only run moved prod")
	}
}

func TestRollbackMovesLabelToOlderVersion(t *testing.T) {
	ctx := context.Background()
	store := assets.NewMemoryStore()
	first, err := store.Put(ctx, assets.Asset{Kind: "prompt", Name: "a/b", Data: []byte("one")}, "one")
	if err != nil {
		t.Fatal(err)
	}
	second, err := store.Put(ctx, assets.Asset{Kind: "prompt", Name: "a/b", Data: []byte("two")}, "two")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Label(ctx, second, "prod"); err != nil {
		t.Fatal(err)
	}
	rolled, err := improve.Rollback(ctx, store, "prompt", "a/b", "prod")
	if err != nil {
		t.Fatal(err)
	}
	if rolled != first {
		t.Fatalf("rolled %+v first %+v", rolled, first)
	}
	got, err := store.ResolveLabel(ctx, "prompt", "a/b", "prod")
	if err != nil {
		t.Fatal(err)
	}
	if got != first {
		t.Fatalf("prod %+v", got)
	}
}

func TestPublishCandidateRefusesConcurrentLatestChange(t *testing.T) {
	ctx := context.Background()
	store := assets.NewMemoryStore()
	base, err := store.Put(ctx, assets.Asset{Kind: "prompt", Name: "a/b", Data: []byte("one")}, "one")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Label(ctx, base, "prod"); err != nil {
		t.Fatal(err)
	}
	c := improve.Candidate{
		Asset: assets.Ref{Kind: "prompt", Name: "a/b"}, Base: base,
		Patch: assets.Patch{Operations: []assets.PatchOperation{{Op: assets.PatchAppend, Text: "two"}}},
	}
	if _, err := store.Put(ctx, assets.Asset{Kind: "prompt", Name: "a/b", Data: []byte("concurrent")}, "concurrent"); err != nil {
		t.Fatal(err)
	}
	if _, err := improve.PublishCandidate(ctx, store, c, "candidate", nil, nil); err == nil || !strings.Contains(err.Error(), "changed after evaluation") {
		t.Fatalf("err %v", err)
	}
}

func TestPublishCandidateRetryAfterPutIsIdempotent(t *testing.T) {
	ctx := context.Background()
	store := assets.NewMemoryStore()
	base, err := store.Put(ctx, assets.Asset{Kind: "prompt", Name: "a/b", Data: []byte("one")}, "one")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Label(ctx, base, "prod"); err != nil {
		t.Fatal(err)
	}
	c := improve.Candidate{
		Optimizer: "test", Asset: assets.Ref{Kind: "prompt", Name: "a/b"}, Base: base,
		Patch: assets.Patch{Operations: []assets.PatchOperation{{Op: assets.PatchAppend, Text: "two"}}},
	}
	_, patched, err := improve.ApplyCandidate(ctx, store, c)
	if err != nil {
		t.Fatal(err)
	}
	meta := map[string]string{"improve.optimizer": "test", "improve.reason": "", "improve.experiment": "e", "improve.baseline_experiment": "b"}
	if _, err := store.Put(ctx, assets.Asset{Kind: "prompt", Name: "a/b", MediaType: "text/markdown", Data: patched, Metadata: meta}, "improve: test"); err != nil {
		t.Fatal(err)
	}
	ref, err := improve.PublishCandidate(ctx, store, c, "candidate", nil, map[string]string{"improve.experiment": "e", "improve.baseline_experiment": "b"})
	if err != nil {
		t.Fatal(err)
	}
	got, err := store.ResolveLabel(ctx, "prompt", "a/b", "candidate")
	if err != nil {
		t.Fatal(err)
	}
	if got != ref {
		t.Fatalf("label %+v ref %+v", got, ref)
	}
}

func TestPublishNewAssetRetryAfterPutIsIdempotent(t *testing.T) {
	ctx := context.Background()
	store := assets.NewMemoryStore()
	c := improve.Candidate{
		Optimizer: "test", Asset: assets.Ref{Kind: "skill", Name: "a/skill"}, BaseMissing: true,
		Patch: assets.Patch{Operations: []assets.PatchOperation{{Op: assets.PatchAppend, Text: "skill"}}},
	}
	patched, err := c.Patch.Apply(nil)
	if err != nil {
		t.Fatal(err)
	}
	meta := map[string]string{"improve.optimizer": "test", "improve.reason": "", "improve.experiment": "e", "improve.baseline_experiment": "b"}
	put, err := store.Put(ctx, assets.Asset{Kind: "skill", Name: "a/skill", MediaType: "text/markdown", Data: patched, Metadata: meta}, "improve: test")
	if err != nil {
		t.Fatal(err)
	}
	ref, err := improve.PublishCandidate(ctx, store, c, "prod", nil, map[string]string{"improve.experiment": "e", "improve.baseline_experiment": "b"})
	if err != nil {
		t.Fatal(err)
	}
	if ref != put {
		t.Fatalf("ref %+v put %+v", ref, put)
	}
}

type failOncePutStore struct {
	assets.Store
	fail atomic.Bool
}

func (s *failOncePutStore) ResolveLabel(ctx context.Context, kind, name, label string) (assets.Ref, error) {
	return s.Store.(assets.LabelStore).ResolveLabel(ctx, kind, name, label)
}

func (s *failOncePutStore) Put(ctx context.Context, a assets.Asset, msg string) (assets.Ref, error) {
	if s.fail.CompareAndSwap(true, false) {
		return assets.Ref{}, errors.New("injected store failure")
	}
	return s.Store.Put(ctx, a, msg)
}

func TestImproveRetriesTransientPublicationFailure(t *testing.T) {
	ctx := context.Background()
	threads := log.NewMemory()
	h, err := threads.Create(ctx, log.Header{ID: "case", Meta: map[string]string{"agent": "support"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := improve.AppendSignal(ctx, h, improve.Signal{Kind: improve.SignalNegative, Text: "bad"}); err != nil {
		t.Fatal(err)
	}
	_ = h.Close()
	store := &failOncePutStore{Store: assets.NewMemoryStore()}
	base, err := store.Put(ctx, assets.Asset{Kind: "prompt", Name: "support/system", Data: []byte("base")}, "base")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Label(ctx, base, "prod"); err != nil {
		t.Fatal(err)
	}
	store.fail.Store(true)
	ds := evals.Dataset{Cases: []evals.Case{{ID: "case", Input: "q", Expected: evals.Expectation{Text: "answer"}}}}
	target := evals.TargetFunc(func(context.Context, string) (string, error) { return "answer", nil })
	cfg := improve.Config{
		Agent: "support", Assets: store, Threads: threads, RunID: "improve/retry-publish",
		Optimizers: []improve.Optimizer{improve.PromptRewriter{}}, Dataset: &ds,
		Evaluators: []evals.Evaluator{evals.ExactMatch()}, BaselineTarget: target,
		CandidateTarget: func(context.Context, improve.Candidate, []byte) (evals.Target, error) { return target, nil },
		Publish:         true,
	}
	if r, err := improve.Improve(ctx, cfg); err == nil {
		t.Fatalf("first run unexpectedly succeeded: %+v", r.Candidates)
	} else {
		t.Logf("first err %v", err)
	}
	report, err := improve.Improve(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Candidates) != 1 || report.Candidates[0].Status != "published" {
		t.Fatalf("report %+v", report.Candidates)
	}
}

func TestImproveRetriesInterruptedEvaluation(t *testing.T) {
	ctx := context.Background()
	threads := log.NewMemory()
	h, err := threads.Create(ctx, log.Header{ID: "case", Meta: map[string]string{"agent": "support"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := improve.AppendSignal(ctx, h, improve.Signal{Kind: improve.SignalNegative, Text: "bad"}); err != nil {
		t.Fatal(err)
	}
	_ = h.Close()
	store := assets.NewMemoryStore()
	base, err := store.Put(ctx, assets.Asset{Kind: "prompt", Name: "support/system", Data: []byte("base")}, "base")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Label(ctx, base, "prod"); err != nil {
		t.Fatal(err)
	}
	ds := evals.Dataset{Cases: []evals.Case{{ID: "case", Input: "q", Expected: evals.Expectation{Text: "answer"}}}}
	var interrupt atomic.Bool
	interrupt.Store(true)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	baselineCalls := 0
	baseline := evals.TargetFunc(func(context.Context, string) (string, error) {
		baselineCalls++
		if interrupt.CompareAndSwap(true, false) {
			cancel()
			return "", context.Canceled
		}
		return "answer", nil
	})
	target := evals.TargetFunc(func(context.Context, string) (string, error) { return "answer", nil })
	cfg := improve.Config{
		Agent: "support", Assets: store, Threads: threads, RunID: "improve/retry-evaluation",
		Optimizers: []improve.Optimizer{improve.PromptRewriter{}}, Dataset: &ds,
		Evaluators: []evals.Evaluator{evals.ExactMatch()}, BaselineTarget: baseline,
		CandidateTarget: func(context.Context, improve.Candidate, []byte) (evals.Target, error) { return target, nil },
		Publish:         true,
	}
	if _, err := improve.Improve(runCtx, cfg); err == nil {
		t.Fatal("interrupted run unexpectedly succeeded")
	}
	report, err := improve.Improve(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Candidates) != 1 || report.Candidates[0].Status != "published" {
		t.Fatalf("report %+v", report.Candidates)
	}
	if baselineCalls < 2 {
		t.Fatalf("baseline calls %d", baselineCalls)
	}
}

func TestImproveRejectsFailedBaseline(t *testing.T) {
	ctx := context.Background()
	threads := log.NewMemory()
	h, err := threads.Create(ctx, log.Header{ID: "case", Meta: map[string]string{"agent": "support"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := improve.AppendSignal(ctx, h, improve.Signal{Kind: improve.SignalNegative, Text: "bad"}); err != nil {
		t.Fatal(err)
	}
	_ = h.Close()
	store := assets.NewMemoryStore()
	base, err := store.Put(ctx, assets.Asset{Kind: "prompt", Name: "support/system", Data: []byte("base")}, "base")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Label(ctx, base, "prod"); err != nil {
		t.Fatal(err)
	}
	ds := evals.Dataset{Cases: []evals.Case{{ID: "case", Input: "q", Expected: evals.Expectation{Text: "answer"}}}}
	target := evals.TargetFunc(func(context.Context, string) (string, error) { return "answer", nil })
	report, err := improve.Improve(ctx, improve.Config{
		Agent: "support", Assets: store, Threads: threads, RunID: "improve/failed-baseline",
		Optimizers: []improve.Optimizer{improve.PromptRewriter{}}, Dataset: &ds,
		Evaluators:      []evals.Evaluator{evals.ExactMatch()},
		BaselineTarget:  evals.TargetFunc(func(context.Context, string) (string, error) { return "", errors.New("baseline command failed") }),
		CandidateTarget: func(context.Context, improve.Candidate, []byte) (evals.Target, error) { return target, nil },
		Publish:         true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Candidates) != 1 || report.Candidates[0].Status != "rejected" {
		t.Fatalf("report %+v", report.Candidates)
	}
	if !strings.Contains(strings.Join(report.Candidates[0].Problems, ";"), "baseline target errors") {
		t.Fatalf("problems %+v", report.Candidates[0].Problems)
	}
}

func TestTargetAssetsKeepUnsupportedCandidateProposalOnly(t *testing.T) {
	ctx := context.Background()
	threads := log.NewMemory()
	h, err := threads.Create(ctx, log.Header{ID: "case", Meta: map[string]string{"agent": "support"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := improve.AppendSignal(ctx, h, improve.Signal{Kind: improve.SignalToolError, Tool: "write_file", Text: "failed"}); err != nil {
		t.Fatal(err)
	}
	_ = h.Close()
	store := assets.NewMemoryStore()
	ds := evals.Dataset{Cases: []evals.Case{{ID: "case", Input: "q", Expected: evals.Expectation{Text: "answer"}}}}
	target := evals.TargetFunc(func(context.Context, string) (string, error) { return "answer", nil })
	factoryCalls := 0
	report, err := improve.Improve(ctx, improve.Config{
		Agent: "support", Assets: store, Threads: threads, RunID: "improve/target-assets",
		Optimizers: []improve.Optimizer{improve.ToolDescriber{}}, Dataset: &ds,
		Evaluators: []evals.Evaluator{evals.ExactMatch()}, BaselineTarget: target,
		CandidateTarget: func(context.Context, improve.Candidate, []byte) (evals.Target, error) {
			factoryCalls++
			return target, nil
		},
		TargetAssets: []assets.Ref{{Kind: "prompt", Name: "support/system"}},
		Publish:      true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Candidates) != 1 || report.Candidates[0].Status != "proposed" {
		t.Fatalf("report %+v", report.Candidates)
	}
	if factoryCalls != 0 {
		t.Fatalf("unsupported asset evaluated %d times", factoryCalls)
	}
}

func TestImproveMergesSameAssetCandidates(t *testing.T) {
	ctx := context.Background()
	threads := log.NewMemory()
	h, err := threads.Create(ctx, log.Header{ID: "mixed", Meta: map[string]string{"agent": "support"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, msg := range []schema.Message{
		{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "how?"}}},
		{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: "use export"}}},
	} {
		e, err := log.Message.New(msg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.Append(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	if err := improve.AppendSignal(ctx, h, improve.Signal{Kind: improve.SignalPositive, Text: "good"}); err != nil {
		t.Fatal(err)
	}
	if err := improve.AppendSignal(ctx, h, improve.Signal{Kind: improve.SignalNegative, Text: "but unclear"}); err != nil {
		t.Fatal(err)
	}
	_ = h.Close()
	store := assets.NewMemoryStore()
	base, err := store.Put(ctx, assets.Asset{Kind: "prompt", Name: "support/system", Data: []byte("base")}, "base")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Label(ctx, base, "prod"); err != nil {
		t.Fatal(err)
	}
	ds := evals.Dataset{Cases: []evals.Case{{ID: "case", Input: "q", Expected: evals.Expectation{Text: "answer"}}}}
	target := evals.TargetFunc(func(context.Context, string) (string, error) { return "answer", nil })
	report, err := improve.Improve(ctx, improve.Config{
		Agent: "support", Assets: store, Threads: threads, RunID: "improve/merge-same-asset",
		Optimizers: []improve.Optimizer{improve.PromptRewriter{}, improve.FewShotSelector{}}, Dataset: &ds,
		Evaluators: []evals.Evaluator{evals.ExactMatch()}, BaselineTarget: target,
		CandidateTarget: func(context.Context, improve.Candidate, []byte) (evals.Target, error) { return target, nil },
		Publish:         true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Candidates) != 1 {
		t.Fatalf("candidates %+v", report.Candidates)
	}
	if report.Candidates[0].Status != "published" {
		t.Fatalf("candidate %+v", report.Candidates[0])
	}
	published, err := store.Get(ctx, report.Candidates[0].Published)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(published.Data), "Learned failure guidance") || !strings.Contains(string(published.Data), "Validated examples") {
		t.Fatalf("published data %q", published.Data)
	}
}

func TestImproveMergesSharedToolDescriptionLessons(t *testing.T) {
	ctx := context.Background()
	threads := log.NewMemory()
	h, err := threads.Create(ctx, log.Header{ID: "tools", Meta: map[string]string{"agent": "support"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tool := range []string{"read_file", "write_file"} {
		if err := improve.AppendSignal(ctx, h, improve.Signal{Kind: improve.SignalToolError, Tool: tool, Text: "failed"}); err != nil {
			t.Fatal(err)
		}
	}
	_ = h.Close()
	store := assets.NewMemoryStore()
	base, err := store.Put(ctx, assets.Asset{Kind: "tool_desc", Name: "shared/tools", Data: []byte("shared base")}, "base")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Label(ctx, base, "prod"); err != nil {
		t.Fatal(err)
	}
	ds := evals.Dataset{Cases: []evals.Case{{ID: "case", Input: "q", Expected: evals.Expectation{Text: "answer"}}}}
	target := evals.TargetFunc(func(context.Context, string) (string, error) { return "answer", nil })
	report, err := improve.Improve(ctx, improve.Config{
		Agent: "support", Assets: store, Threads: threads, RunID: "improve/shared-tools",
		Optimizers: []improve.Optimizer{improve.ToolDescriber{Tools: map[string]string{
			"read_file":  "shared/tools",
			"write_file": "shared/tools",
		}}}, Dataset: &ds,
		Evaluators: []evals.Evaluator{evals.ExactMatch()}, BaselineTarget: target,
		CandidateTarget: func(context.Context, improve.Candidate, []byte) (evals.Target, error) { return target, nil },
		Publish:         true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Candidates) != 1 || report.Candidates[0].Status != "published" {
		t.Fatalf("report %+v", report.Candidates)
	}
	published, err := store.Get(ctx, report.Candidates[0].Published)
	if err != nil {
		t.Fatal(err)
	}
	text := string(published.Data)
	for _, want := range []string{"## Failure lessons: read_file", "## Failure lessons: write_file", "Before calling read_file", "Before calling write_file"} {
		if !strings.Contains(text, want) {
			t.Fatalf("published data missing %q:\n%s", want, text)
		}
	}
}

func TestAssetRefPinWinsOverMappedToolDescription(t *testing.T) {
	ctx := context.Background()
	threads := log.NewMemory()
	h, err := threads.Create(ctx, log.Header{ID: "tools", Meta: map[string]string{"agent": "support"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := improve.AppendSignal(ctx, h, improve.Signal{Kind: improve.SignalToolError, Tool: "write_file", Text: "failed"}); err != nil {
		t.Fatal(err)
	}
	_ = h.Close()
	store := assets.NewMemoryStore()
	pinned, err := store.Put(ctx, assets.Asset{Kind: "tool_desc", Name: "shared/tools", Data: []byte("v1")}, "v1")
	if err != nil {
		t.Fatal(err)
	}
	latest, err := store.Put(ctx, assets.Asset{Kind: "tool_desc", Name: "shared/tools", Data: []byte("v2")}, "v2")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Label(ctx, latest, "prod"); err != nil {
		t.Fatal(err)
	}
	ds := evals.Dataset{Cases: []evals.Case{{ID: "case", Input: "q", Expected: evals.Expectation{Text: "answer"}}}}
	target := evals.TargetFunc(func(context.Context, string) (string, error) { return "answer", nil })
	factoryCalls := 0
	report, err := improve.Improve(ctx, improve.Config{
		Agent: "support", Assets: store, Threads: threads, RunID: "improve/pinned-tool-asset",
		Optimizers: []improve.Optimizer{improve.ToolDescriber{Tools: map[string]string{"write_file": "shared/tools"}}},
		AssetRefs:  []assets.Ref{pinned},
		Dataset:    &ds, Evaluators: []evals.Evaluator{evals.ExactMatch()}, BaselineTarget: target,
		CandidateTarget: func(context.Context, improve.Candidate, []byte) (evals.Target, error) {
			factoryCalls++
			return target, nil
		},
		Publish: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Candidates) != 1 || report.Candidates[0].Status != "failed" {
		t.Fatalf("report %+v", report.Candidates)
	}
	if !strings.Contains(report.Candidates[0].Error, "asset changed") {
		t.Fatalf("error %q", report.Candidates[0].Error)
	}
	if factoryCalls != 0 {
		t.Fatalf("stale pinned asset evaluated %d times", factoryCalls)
	}
}

func TestOptimizerPinWinsOverUnpinnedAssetRef(t *testing.T) {
	ctx := context.Background()
	threads := log.NewMemory()
	h, err := threads.Create(ctx, log.Header{ID: "case", Meta: map[string]string{"agent": "support"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := improve.AppendSignal(ctx, h, improve.Signal{Kind: improve.SignalNegative, Text: "wrong"}); err != nil {
		t.Fatal(err)
	}
	_ = h.Close()
	store := assets.NewMemoryStore()
	pinned, err := store.Put(ctx, assets.Asset{Kind: "prompt", Name: "support/system", Data: []byte("v1")}, "v1")
	if err != nil {
		t.Fatal(err)
	}
	latest, err := store.Put(ctx, assets.Asset{Kind: "prompt", Name: "support/system", Data: []byte("v2")}, "v2")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Label(ctx, latest, "prod"); err != nil {
		t.Fatal(err)
	}
	ds := evals.Dataset{Cases: []evals.Case{{ID: "case", Input: "q", Expected: evals.Expectation{Text: "answer"}}}}
	target := evals.TargetFunc(func(context.Context, string) (string, error) { return "answer", nil })
	factoryCalls := 0
	report, err := improve.Improve(ctx, improve.Config{
		Agent: "support", Assets: store, Threads: threads, RunID: "improve/pinned-optimizer-asset",
		Optimizers: []improve.Optimizer{improve.PromptRewriter{Asset: pinned}},
		AssetRefs:  []assets.Ref{{Kind: "prompt", Name: "support/system"}},
		Dataset:    &ds, Evaluators: []evals.Evaluator{evals.ExactMatch()}, BaselineTarget: target,
		CandidateTarget: func(context.Context, improve.Candidate, []byte) (evals.Target, error) {
			factoryCalls++
			return target, nil
		},
		Publish: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Candidates) != 1 || report.Candidates[0].Status != "failed" {
		t.Fatalf("report %+v", report.Candidates)
	}
	if !strings.Contains(report.Candidates[0].Error, "asset changed") {
		t.Fatalf("error %q", report.Candidates[0].Error)
	}
	if factoryCalls != 0 {
		t.Fatalf("stale pinned asset evaluated %d times", factoryCalls)
	}
}

func TestDefaultOptimizersFollowConfiguredAssetNames(t *testing.T) {
	ctx := context.Background()
	threads := log.NewMemory()
	h, err := threads.Create(ctx, log.Header{ID: "case", Meta: map[string]string{"agent": "support"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := improve.AppendSignal(ctx, h, improve.Signal{Kind: improve.SignalToolError, Tool: "write_file", Text: "failed"}); err != nil {
		t.Fatal(err)
	}
	_ = h.Close()
	report, err := improve.Improve(ctx, improve.Config{
		Agent: "support", Threads: threads, RunID: "improve/default-override",
		PromptAsset: "custom/prompt", ToolAssets: map[string]string{"write_file": "custom/write-file"},
	})
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, c := range report.Candidates {
		seen[improve.AssetKey(c.Candidate.Asset.Kind, c.Candidate.Asset.Name)] = true
	}
	if !seen["prompt/custom/prompt"] || !seen["tool_desc/custom/write-file"] {
		t.Fatalf("candidates %+v seen %v", report.Candidates, seen)
	}
}

func TestImprovePublishesNewDistilledSkill(t *testing.T) {
	ctx := context.Background()
	threads := log.NewMemory()
	h, err := threads.Create(ctx, log.Header{ID: "success", Meta: map[string]string{"agent": "support"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, msg := range []schema.Message{
		{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "how?"}}},
		{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: "use export"}}},
	} {
		e, err := log.Message.New(msg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.Append(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	if err := improve.AppendSignal(ctx, h, improve.Signal{Kind: improve.SignalPositive, Text: "good"}); err != nil {
		t.Fatal(err)
	}
	_ = h.Close()
	store := assets.NewMemoryStore()
	ds := evals.Dataset{Cases: []evals.Case{{ID: "case", Input: "q", Expected: evals.Expectation{Text: "answer"}}}}
	target := evals.TargetFunc(func(context.Context, string) (string, error) { return "answer", nil })
	report, err := improve.Improve(ctx, improve.Config{
		Agent: "support", Assets: store, Threads: threads, RunID: "improve/new-skill",
		Optimizers: []improve.Optimizer{improve.SkillDistiller{}}, Dataset: &ds,
		Evaluators: []evals.Evaluator{evals.ExactMatch()}, BaselineTarget: target,
		CandidateTarget: func(context.Context, improve.Candidate, []byte) (evals.Target, error) { return target, nil },
		Promote:         true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Candidates) != 1 || report.Candidates[0].Status != "published" {
		t.Fatalf("report %+v", report.Candidates)
	}
	if _, err := store.ResolveLabel(ctx, "skill", "support/skills/distilled", "prod"); err != nil {
		t.Fatal(err)
	}
}

func TestStagedPublicationRequiresProdLabel(t *testing.T) {
	ctx := context.Background()
	store := assets.NewMemoryStore()
	base, err := store.Put(ctx, assets.Asset{Kind: "prompt", Name: "a/b", Data: []byte("one")}, "one")
	if err != nil {
		t.Fatal(err)
	}
	_, err = improve.PublishCandidate(ctx, store, improve.Candidate{
		Asset: assets.Ref{Kind: "prompt", Name: "a/b"}, Base: base,
		Patch: assets.Patch{Operations: []assets.PatchOperation{{Op: assets.PatchAppend, Text: "two"}}},
	}, "candidate", nil, nil)
	if err == nil || !strings.Contains(err.Error(), "requires an existing prod label") {
		t.Fatalf("err %v", err)
	}
}

func TestExecutableKindsAreNotPublishable(t *testing.T) {
	_, err := improve.PublishCandidate(context.Background(), assets.NewMemoryStore(), improve.Candidate{
		Asset: assets.Ref{Kind: "profile", Name: "a/b"},
		Patch: assets.Patch{Operations: []assets.PatchOperation{{Op: assets.PatchAppend, Text: "x"}}},
	}, "candidate", nil, nil)
	if err == nil || !strings.Contains(err.Error(), "not publishable") {
		t.Fatalf("err %v", err)
	}
}
