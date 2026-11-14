package agentkit

import (
	"context"
	"encoding/json"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
)

// ModelCall is one model call as it really happened: the request after
// every middleware (what the model saw), the reply, and the provider's
// raw HTTP exchanges (credentials never recorded; bodies capped at
// model.CaptureLimit). Debugging only — it holds prompts and answers.
type ModelCall struct {
	ID           string          `json:"id"`
	Thread       string          `json:"thread"`
	CheckpointID string          `json:"checkpoint_id,omitempty"` // the checkpoint the model step ran from
	Step         int             `json:"step"`
	Agent        string          `json:"agent,omitempty"`
	Provider     string          `json:"provider,omitempty"`
	Model        string          `json:"model,omitempty"`
	StartedAt    time.Time       `json:"started_at"`
	DurationMS   int64           `json:"duration_ms"`
	Request      json.RawMessage `json:"request"`
	Response     *schema.Message `json:"response,omitempty"`
	Error        string          `json:"error,omitempty"`
	// Raw are the HTTP attempts with the provider (retries included);
	// empty for models that are not HTTP adapters (fakes, local).
	Raw []model.Attempt `json:"raw,omitempty"`
}

// ModelLog receives every model call of agents built WithModelLog.
type ModelLog interface {
	Record(ctx context.Context, c ModelCall)
}

// MemoryModelLog keeps the last calls per thread in memory (default 200
// per thread, 1000 threads); its ModelCalls feeds the kernel inspector's
// Model I/O tab (inspect.Options.ModelLog).
type MemoryModelLog struct {
	mu      sync.Mutex
	per     int
	threads int
	calls   map[string][]ModelCall
	order   []string
	seq     int
}

// NewModelLog returns an in-memory log keeping perThread calls (0 = 200).
func NewModelLog(perThread int) *MemoryModelLog {
	if perThread <= 0 {
		perThread = 200
	}
	return &MemoryModelLog{per: perThread, threads: 1000, calls: map[string][]ModelCall{}}
}

// Record implements ModelLog.
func (l *MemoryModelLog) Record(_ context.Context, c ModelCall) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.seq++
	if c.ID == "" {
		c.ID = "mc" + strconv.Itoa(l.seq)
	}
	if _, ok := l.calls[c.Thread]; !ok {
		l.order = append(l.order, c.Thread)
		if len(l.order) > l.threads {
			delete(l.calls, l.order[0])
			l.order = l.order[1:]
		}
	}
	cs := append(l.calls[c.Thread], c)
	if len(cs) > l.per {
		cs = cs[len(cs)-l.per:]
	}
	l.calls[c.Thread] = cs
}

// Calls returns a thread's recorded calls, oldest first — with those of
// the threads below it (deep sub-agents run on "<thread>/task/<call>").
func (l *MemoryModelLog) Calls(thread string) []ModelCall {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := append([]ModelCall(nil), l.calls[thread]...)
	for id, cs := range l.calls {
		if strings.HasPrefix(id, thread+"/") {
			out = append(out, cs...)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].StartedAt.Before(out[j].StartedAt) })
	return out
}

// ModelCalls implements inspect.ModelLog.
func (l *MemoryModelLog) ModelCalls(thread string) any { return l.Calls(thread) }

// WithModelLog records every model call (request as sent, reply, raw
// provider exchanges) into log — for debugging; the records contain the
// prompts and answers.
func WithModelLog(log ModelLog) Option {
	return func(c *config) error { c.modelLog = log; return nil }
}

// wireRequest is model.Request as the log shows it.
type wireRequest struct {
	System          string                     `json:"system,omitempty"`
	Messages        []schema.Message           `json:"messages"`
	Tools           []model.ToolDef            `json:"tools,omitempty"`
	ToolChoice      string                     `json:"tool_choice,omitempty"`
	MaxOutputTokens int                        `json:"max_output_tokens,omitempty"`
	Temperature     *float64                   `json:"temperature,omitempty"`
	TopP            *float64                   `json:"top_p,omitempty"`
	Stop            []string                   `json:"stop,omitempty"`
	Thinking        *model.Thinking            `json:"thinking,omitempty"`
	Options         map[string]json.RawMessage `json:"options,omitempty"`
	ResponseFormat  *model.ResponseFormat      `json:"response_format,omitempty"`
}

func (a *Agent) logModelCall(ctx context.Context, m model.Model, req *model.Request, start time.Time, msg *schema.Message, err error, capture *model.Capture) {
	info := m.Info()
	raw, _ := json.Marshal(wireRequest{System: req.System, Messages: req.Messages, Tools: req.Tools, ToolChoice: req.ToolChoice,
		MaxOutputTokens: req.MaxOutputTokens, Temperature: req.Temperature, TopP: req.TopP, Stop: req.Stop, Thinking: req.Thinking,
		Options: req.Options, ResponseFormat: req.ResponseFormat})
	c := ModelCall{Agent: a.cfg.name, Provider: info.Provider, Model: info.Model, StartedAt: start.UTC(),
		DurationMS: time.Since(start).Milliseconds(), Request: raw, Response: msg, Raw: capture.Attempts()}
	if ti, ok := kernel.Info(ctx); ok {
		c.Thread, c.CheckpointID, c.Step = ti.ThreadID, ti.CheckpointID, ti.Step
	}
	if err != nil {
		c.Error = err.Error()
	}
	a.cfg.modelLog.Record(context.WithoutCancel(ctx), c)
}
