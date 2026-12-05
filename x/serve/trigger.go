package serve

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/schema"
)

// Trigger starts external work. Implementations must return when ctx ends.
type Trigger interface {
	Start(context.Context, *Server) error
}

// TriggerFunc adapts a function to Trigger.
type TriggerFunc func(context.Context, *Server) error

func (f TriggerFunc) Start(ctx context.Context, s *Server) error { return f(ctx, s) }

// IntervalTrigger repeatedly submits one input. It is the built-in scheduler
// primitive for fixed-period schedules.
type IntervalTrigger struct {
	Every    time.Duration
	Tenant   string
	Agent    string
	Thread   string
	Prompt   string
	Messages []schema.Message
}

func (t IntervalTrigger) Start(ctx context.Context, s *Server) error {
	if t.Every <= 0 {
		return nil
	}
	tick := time.NewTicker(t.Every)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
			in := agent.Input{Messages: append([]schema.Message(nil), t.Messages...)}
			if t.Prompt != "" {
				in = agent.Prompt(t.Prompt)
			}
			_, _ = s.EnqueueRunFor(ctx, t.Tenant, t.Agent, t.Thread, in)
		}
	}
}

// CronTrigger submits one input on a standard five-field cron schedule.
type CronTrigger struct {
	Schedule string
	Tenant   string
	Agent    string
	Thread   string
	Prompt   string
	Messages []schema.Message
}

func (t CronTrigger) Validate() error {
	if t.Schedule == "" {
		return nil
	}
	_, err := cron.ParseStandard(t.Schedule)
	return err
}

func (t CronTrigger) Start(ctx context.Context, s *Server) error {
	if t.Schedule == "" {
		return nil
	}
	c := cron.New()
	_, err := c.AddFunc(t.Schedule, func() {
		in := agent.Input{Messages: append([]schema.Message(nil), t.Messages...)}
		if t.Prompt != "" {
			in = agent.Prompt(t.Prompt)
		}
		_, _ = s.EnqueueRunFor(ctx, t.Tenant, t.Agent, t.Thread, in)
	})
	if err != nil {
		return err
	}
	c.Start()
	<-ctx.Done()
	<-c.Stop().Done()
	return nil
}

// WebhookTrigger exposes POST /v1/triggers/{id}. The request body is JSON;
// prompt uses it as text when Template is empty. This deliberately small
// mapping surface keeps arbitrary payload transformation in host extensions.
type WebhookTrigger struct {
	ID       string
	Tenant   string
	Agent    string
	Thread   string
	Template string
}

func webhookTenant(t WebhookTrigger) string {
	if t.Tenant != "" {
		return t.Tenant
	}
	if parts := strings.SplitN(t.Thread, "/", 2); len(parts) == 2 {
		return parts[0]
	}
	return ""
}

func (s *Server) handleTrigger(w http.ResponseWriter, r *http.Request) {
	if !s.authorize(w, r, ScopeWrite) {
		return
	}
	id := r.PathValue("trigger")
	for _, t := range s.cfg.Webhooks {
		if t.ID != id {
			continue
		}
		if !s.authorizeThreadID(w, r, t.Thread, ScopeWrite) {
			return
		}
		var body json.RawMessage
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(&body); err != nil {
			writeErr(w, errBadRequest(err.Error()))
			return
		}
		prompt := t.Template
		if prompt == "" {
			prompt = string(body)
		} else {
			prompt = strings.ReplaceAll(prompt, "{{body}}", string(body))
		}
		run, err := s.EnqueueRunFor(r.Context(), webhookTenant(t), t.Agent, t.Thread, agent.Prompt(prompt))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 202, map[string]string{"run": run})
		return
	}
	writeErr(w, errNotFound("trigger"))
}
