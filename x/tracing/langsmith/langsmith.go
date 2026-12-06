// Package langsmith exports unified execution callbacks as a LangSmith run tree.
package langsmith

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/x/tracing"
)

type Config struct {
	Endpoint, APIKey, Project string
	Client                    *http.Client
}
type Exporter struct {
	cfg Config

	mu     sync.Mutex
	orders map[string]string
	runIDs map[string]string
}

func New(cfg Config) *Exporter {
	if cfg.Endpoint == "" {
		cfg.Endpoint = "https://api.smith.langchain.com"
	}
	cfg.Endpoint = strings.TrimSuffix(cfg.Endpoint, "/")
	if cfg.Project == "" {
		cfg.Project = "default"
	}
	if cfg.Client == nil {
		cfg.Client = &http.Client{Timeout: 10 * time.Second}
	}
	return &Exporter{cfg: cfg, orders: map[string]string{}, runIDs: map[string]string{}}
}

func runType(k agent.Kind) string {
	switch k {
	case agent.KindModel:
		return "llm"
	case agent.KindTool:
		return "tool"
	case agent.KindRetriever:
		return "retriever"
	default:
		return "chain"
	}
}

// FromEnv reads LANGSMITH_ENDPOINT/LANGCHAIN_ENDPOINT, LANGSMITH_API_KEY or
// LANGCHAIN_API_KEY and LANGSMITH_PROJECT/LANGCHAIN_PROJECT and returns nil
// when no API key is configured.
func FromEnv() *Exporter { return FromEnvFunc(os.Getenv) }

// FromEnvFunc is FromEnv reading through getenv.
func FromEnvFunc(getenv func(string) string) *Exporter {
	key := getenv("LANGSMITH_API_KEY")
	if key == "" {
		key = getenv("LANGCHAIN_API_KEY")
	}
	if key == "" {
		return nil
	}
	ep := getenv("LANGSMITH_ENDPOINT")
	if ep == "" {
		ep = getenv("LANGCHAIN_ENDPOINT")
	}
	project := getenv("LANGSMITH_PROJECT")
	if project == "" {
		project = getenv("LANGCHAIN_PROJECT")
	}
	return New(Config{Endpoint: ep, APIKey: key, Project: project})
}

// runUUID converts the exporter-neutral hexadecimal ids into the UUID shape
// required by the LangSmith Runs API, preserving one-to-one mapping.
func runUUID(id string) string {
	sum := sha256.Sum256([]byte(id))
	b := append([]byte(nil), sum[:16]...)
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func dottedTime(t time.Time) string {
	t = t.UTC()
	return t.Format("20060102T150405") + fmt.Sprintf("%06dZ", t.Nanosecond()/1000)
}

func dottedSegment(t time.Time, id string) string { return dottedTime(t) + id }

func (e *Exporter) runIdentity(ev tracing.Event) (id, parent, order string) {
	traceID := runUUID(ev.TraceID)
	spanID := runUUID(ev.SpanID)
	e.mu.Lock()
	defer e.mu.Unlock()
	if ev.Type == tracing.EventEnd || ev.Type == tracing.EventError {
		if stored := e.orders[ev.SpanID]; stored != "" {
			order = stored
		}
		if stored := e.runIDs[ev.SpanID]; stored != "" {
			id = stored
		}
	}
	if id == "" {
		if ev.ParentID == "" {
			id = traceID
		} else {
			id = spanID
		}
	}
	if ev.ParentID != "" {
		parent = e.runIDs[ev.ParentID]
		if parent == "" {
			parent = runUUID(ev.ParentID)
		}
	}
	if order == "" {
		if ev.ParentID == "" {
			order = dottedSegment(ev.Start, id)
		} else {
			parentOrder := e.orders[ev.ParentID]
			if parentOrder == "" {
				parentOrder = dottedSegment(ev.Start, parent)
			}
			order = parentOrder + "." + dottedSegment(ev.Start, id)
		}
	}
	if ev.Type == tracing.EventStart {
		e.orders[ev.SpanID] = order
		e.runIDs[ev.SpanID] = id
	} else if ev.Type == tracing.EventEnd || ev.Type == tracing.EventError {
		delete(e.orders, ev.SpanID)
		delete(e.runIDs, ev.SpanID)
	}
	return id, parent, order
}

func (e *Exporter) Export(ctx context.Context, events []tracing.Event) error {
	post := make([]any, 0)
	patch := make([]any, 0)
	for _, ev := range events {
		if ev.Type == tracing.EventStream {
			continue
		}
		id, parent, order := e.runIdentity(ev)
		base := map[string]any{"id": id, "name": ev.Name, "run_type": runType(ev.Kind), "trace_id": runUUID(ev.TraceID), "dotted_order": order, "session_name": e.cfg.Project, "extra": map[string]any{"metadata": ev.Attrs, "threads3": map[string]any{"thread": ev.Thread, "step_key": ev.StepKey}}}
		if parent != "" {
			base["parent_run_id"] = parent
		}
		switch ev.Type {
		case tracing.EventStart:
			base["start_time"] = ev.Start.Format(time.RFC3339Nano)
			if ev.Input != nil {
				base["inputs"] = ev.Input
			}
			post = append(post, base)
		case tracing.EventEnd, tracing.EventError:
			base["start_time"] = ev.Start.Format(time.RFC3339Nano)
			base["end_time"] = ev.End.Format(time.RFC3339Nano)
			if ev.Input != nil {
				base["inputs"] = ev.Input
			}
			if ev.Output != nil {
				base["outputs"] = ev.Output
			}
			if ev.Error != "" {
				base["error"] = ev.Error
			}
			if ev.Usage != nil {
				base["extra"].(map[string]any)["usage"] = ev.Usage
				base["extra"].(map[string]any)["cost_usd"] = ev.Attrs["threads3.cost_usd"]
			}
			patch = append(patch, base)
		}
	}
	if len(post) == 0 && len(patch) == 0 {
		return nil
	}
	return e.post(ctx, map[string]any{"post": post, "patch": patch})
}
func (e *Exporter) post(ctx context.Context, payload any) error {
	raw, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(ctx, "POST", e.cfg.Endpoint+"/api/v1/runs/batch", bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if e.cfg.APIKey != "" {
		req.Header.Set("x-api-key", e.cfg.APIKey)
	}
	var last error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt != 0 {
			req, err = http.NewRequestWithContext(ctx, "POST", e.cfg.Endpoint+"/api/v1/runs/batch", bytes.NewReader(raw))
			if err != nil {
				return err
			}
			req.Header.Set("Content-Type", "application/json")
			if e.cfg.APIKey != "" {
				req.Header.Set("x-api-key", e.cfg.APIKey)
			}
		}
		resp, err := e.cfg.Client.Do(req)
		if err == nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode < 400 {
				return nil
			}
			last = fmt.Errorf("langsmith export status %s", resp.Status)
			if resp.StatusCode != http.StatusTooManyRequests && resp.StatusCode < 500 {
				return last
			}
		} else {
			last = err
		}
		select {
		case <-time.After(time.Duration(100*(1<<attempt)) * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return last
}

// NewHandler builds a unified callback handler exporting to LangSmith.
func NewHandler(cfg Config, hcfg tracing.HandlerConfig) *tracing.Handler {
	hcfg.Exporter = New(cfg)
	return tracing.NewHandler(hcfg)
}
