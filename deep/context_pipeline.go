package deep

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/agent/contextplan"
	"github.com/threads3/threads3/ext"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/model/catalog"
	"github.com/threads3/threads3/schema"
)

type contextOffloadStore struct{ backend Backend }

func (s contextOffloadStore) Put(ctx context.Context, key string, data []byte) (string, []log.Entry, error) {
	sum := sha256.Sum256(data)
	name := key + "-" + hex.EncodeToString(sum[:4])
	p := "/large_tool_results/context-" + label(name) + ".txt"
	if inState(s.backend, p) {
		e, err := fileUpdateEntry(map[string]*FileData{p: newFileData(data)})
		return p, []log.Entry{e}, err
	}
	return p, nil, s.backend.Write(ctx, p, data)
}

func pipelineCatalogModel(m model.Model) catalog.Model {
	if m == nil {
		return catalog.Model{}
	}
	info := m.Info()
	cm, ok := catalog.DefaultCatalog().Lookup(info.Provider + ":" + info.Model)
	if !ok {
		cm = catalog.Model{Provider: info.Provider, ID: info.Model, Display: info.Model}
	}
	caps := m.Capabilities()
	if cm.Context == 0 || caps.MaxContext > 0 && caps.MaxContext < cm.Context {
		cm.Context = caps.MaxContext
	}
	if cm.MaxOutput == 0 || caps.MaxOutput > 0 && caps.MaxOutput < cm.MaxOutput {
		cm.MaxOutput = caps.MaxOutput
	}
	return cm
}

func deepSummarizer(cfg *config, m model.Model) contextplan.SummarizeFunc {
	if cfg.extensions == nil {
		return nil
	}
	fallback := contextplan.ModelSummarizer(m)
	return func(ctx context.Context, req *model.Request) (string, string, string, *schema.Usage, error) {
		ev := ext.CompactionEvent{Prompt: req.System}
		if rt := agent.RuntimeOf(ctx); rt != nil {
			ev.Thread = rt.Thread
		}
		raw, err := json.Marshal(req.Messages)
		if err != nil {
			return "", "", "", nil, err
		}
		if err := json.Unmarshal(raw, &ev.Messages); err != nil {
			return "", "", "", nil, err
		}
		if err := ext.Dispatch(ctx, cfg.extensions, ext.EventCompactionSummarize, &ev); err != nil {
			return "", "", "", nil, err
		}
		if ev.Handled {
			if ev.Summary == "" {
				return "", "", "", nil, fmt.Errorf("compaction/summarize handled without a summary")
			}
			return ev.Summary, ev.Provider, ev.Model, ev.Usage, nil
		}
		cp := *req
		cp.System = ev.Prompt
		cp.Messages = ev.Messages
		return fallback(ctx, &cp)
	}
}

func contextPlanTransforms(cfg *config, sc SummarizationConfig, m model.Model, includeCompaction bool) []contextplan.Transform {
	out := []contextplan.Transform{
		contextplan.OffloadResults(contextplan.OffloadResultsConfig{Store: contextOffloadStore{backend: cfg.fsBackend()}, ThresholdTokens: 20000, KeepRecent: 8}),
		contextplan.TruncateArgs(contextplan.TruncateArgsConfig{TriggerFraction: 0.5, MaxChars: 2000,
			Tools: []string{ToolWriteFile, ToolEditFile}, Suffix: "…(truncated: the file has the full content)"}),
		contextplan.ClearToolResults(contextplan.ClearToolResultsConfig{TriggerFraction: 0.8, KeepRecent: 12}),
	}
	if includeCompaction {
		out = append(out, contextplan.Summarize(contextplan.SummarizeConfig{
			Model: sc.Model, Summarizer: deepSummarizer(cfg, sc.Model), Prompt: sc.Prompt, Trigger: sc.Trigger,
			KeepFraction: sc.KeepFraction, KeepMessages: sc.KeepMessages, Archive: sc.Archive,
		}))
	}
	out = append(out, contextplan.Fit(), contextplan.CacheLayout(contextplan.CacheLayoutConfig{TTL: cfg.promptCaching}))
	return out
}

func contextPipelineMW(cfg *config, m model.Model, sc SummarizationConfig, includeCompaction bool) agent.Middleware {
	cm := pipelineCatalogModel(m)
	budget := contextplan.Budget{TriggerFraction: sc.TriggerFraction}
	if cm.Context == 0 {
		budget.Window = 170000
	}
	var estimator model.TokenEstimator
	if est, ok := m.(model.TokenEstimator); ok {
		estimator = est
	}
	return contextplan.Middleware(contextplan.Config{Model: cm, Budget: budget, Estimator: estimator, Transforms: contextPlanTransforms(cfg, sc, m, includeCompaction)})
}
