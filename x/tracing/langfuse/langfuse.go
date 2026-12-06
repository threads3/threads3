// Package langfuse exports unified execution callbacks to the Langfuse
// public ingestion API using trace/observation/generation mappings.
package langfuse

import (
	"bytes"
	"context"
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
	Endpoint, PublicKey, SecretKey string
	Client                         *http.Client
}
type Exporter struct {
	cfg  Config
	mu   sync.Mutex
	seen map[string]bool
}

func New(cfg Config) *Exporter {
	if cfg.Endpoint == "" {
		cfg.Endpoint = "https://cloud.langfuse.com"
	}
	cfg.Endpoint = strings.TrimSuffix(cfg.Endpoint, "/")
	if cfg.Client == nil {
		cfg.Client = &http.Client{Timeout: 10 * time.Second}
	}
	return &Exporter{cfg: cfg, seen: map[string]bool{}}
}

// FromEnv reads LANGFUSE_HOST, LANGFUSE_PUBLIC_KEY and LANGFUSE_SECRET_KEY and
// returns nil when no keys are configured.
func FromEnv() *Exporter { return FromEnvFunc(os.Getenv) }

// FromEnvFunc is FromEnv reading through getenv.
func FromEnvFunc(getenv func(string) string) *Exporter {
	if getenv("LANGFUSE_PUBLIC_KEY") == "" && getenv("LANGFUSE_SECRET_KEY") == "" {
		return nil
	}
	return New(Config{Endpoint: getenv("LANGFUSE_HOST"), PublicKey: getenv("LANGFUSE_PUBLIC_KEY"), SecretKey: getenv("LANGFUSE_SECRET_KEY")})
}

func (e *Exporter) Export(ctx context.Context, events []tracing.Event) error {
	batch := make([]any, 0, len(events)*2)
	for _, ev := range events {
		if ev.Type == tracing.EventStream {
			continue
		}
		e.mu.Lock()
		newTrace := !e.seen[ev.TraceID]
		e.seen[ev.TraceID] = true
		e.mu.Unlock()
		if newTrace {
			traceBody := map[string]any{"id": ev.TraceID, "name": "threads3", "metadata": map[string]any{"thread": ev.Thread}}
			batch = append(batch, envelope("trace-create", ev.TraceID+"-trace", ev.Start, traceBody))
		}
		typ := "span-create"
		if ev.Kind == agent.KindModel {
			typ = "generation-create"
		}
		body := map[string]any{"id": ev.SpanID, "traceId": ev.TraceID, "parentObservationId": ev.ParentID, "name": ev.Name, "startTime": ev.Start.Format(time.RFC3339Nano), "metadata": ev.Attrs}
		if ev.ParentID == "" {
			delete(body, "parentObservationId")
		}
		if !ev.End.IsZero() {
			body["endTime"] = ev.End.Format(time.RFC3339Nano)
		}
		if ev.Input != nil {
			body["input"] = ev.Input
		}
		if ev.Output != nil {
			body["output"] = ev.Output
		}
		if ev.Error != "" {
			body["level"] = "ERROR"
			body["statusMessage"] = ev.Error
		}
		if ev.Kind == agent.KindModel {
			_, modelName, _ := strings.Cut(ev.Name, ":")
			if modelName == "" {
				modelName = ev.Name
			}
			body["model"] = modelName
		}
		if ev.Usage != nil {
			usage := map[string]any{"input": ev.Usage.InputTokens + ev.Usage.CacheReadTokens + ev.Usage.CacheWriteTokens, "output": ev.Usage.OutputTokens, "total": ev.Usage.InputTokens + ev.Usage.CacheReadTokens + ev.Usage.CacheWriteTokens + ev.Usage.OutputTokens}
			body["usage"] = usage
			body["usageDetails"] = usage
			if cost, ok := ev.Attrs["threads3.cost_usd"].(float64); ok {
				body["costDetails"] = map[string]any{"total": cost}
			}
		}
		at := ev.Start
		if !ev.End.IsZero() {
			at = ev.End
		}
		if at.IsZero() {
			at = ev.Start
		}
		batch = append(batch, envelope(typ, ev.SpanID+"-"+string(ev.Type), at, body))
	}
	if len(batch) == 0 {
		return nil
	}
	return e.post(ctx, map[string]any{"batch": batch})
}
func envelope(typ, id string, at time.Time, body any) map[string]any {
	if at.IsZero() {
		at = time.Now()
	}
	return map[string]any{"id": id + "-" + typ + "-" + at.Format("20060102150405.000000000"), "type": typ, "timestamp": at.Format(time.RFC3339Nano), "body": body}
}
func (e *Exporter) post(ctx context.Context, payload any) error {
	raw, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(ctx, "POST", e.cfg.Endpoint+"/api/public/ingestion", bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.SetBasicAuth(e.cfg.PublicKey, e.cfg.SecretKey)
	var last error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt != 0 {
			req, err = http.NewRequestWithContext(ctx, "POST", e.cfg.Endpoint+"/api/public/ingestion", bytes.NewReader(raw))
			if err != nil {
				return err
			}
			req.Header.Set("Content-Type", "application/json")
			req.SetBasicAuth(e.cfg.PublicKey, e.cfg.SecretKey)
		}
		resp, err := e.cfg.Client.Do(req)
		if err == nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode < 400 {
				return nil
			}
			last = fmt.Errorf("langfuse export status %s", resp.Status)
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

// NewHandler builds a unified callback handler exporting to Langfuse.
func NewHandler(cfg Config, hcfg tracing.HandlerConfig) *tracing.Handler {
	hcfg.Exporter = New(cfg)
	return tracing.NewHandler(hcfg)
}
