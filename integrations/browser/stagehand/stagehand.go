// Package stagehand serves deep agents' browsers (deep.BrowserProvider)
// through the Stagehand REST API on Browserbase (one cloud browser per
// key: sessions/start, navigate, act, extract, observe, end). Stdlib only;
// keys are sent as headers and never logged.
package stagehand

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/threads3/framework/deep"
)

// DefaultURL is the hosted Stagehand API.
const DefaultURL = "https://api.stagehand.browserbase.com"

// Provider opens one Stagehand session per key.
type Provider struct {
	// APIKey / ProjectID are the Browserbase credentials; ModelAPIKey is
	// the key of the model Stagehand uses for act/extract/observe (pass
	// them from environment variables).
	APIKey, ProjectID, ModelAPIKey string
	// Model is Stagehand's model ("openai/gpt-5.4-mini", ...).
	Model string
	// URL defaults to DefaultURL; HTTP to a client with a 2-minute timeout.
	URL  string
	HTTP *http.Client

	mu       sync.Mutex
	sessions map[string]string // key → session id
}

func (p *Provider) base() string {
	if p.URL != "" {
		return strings.TrimSuffix(p.URL, "/")
	}
	return DefaultURL
}

func (p *Provider) client() *http.Client {
	if p.HTTP != nil {
		return p.HTTP
	}
	return &http.Client{Timeout: 2 * time.Minute}
}

// call posts body to path and decodes {success, data} into out.
func (p *Provider) call(ctx context.Context, path string, body, out any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.base()+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-bb-api-key", p.APIKey)
	req.Header.Set("x-bb-project-id", p.ProjectID)
	if p.ModelAPIKey != "" {
		req.Header.Set("x-model-api-key", p.ModelAPIKey)
	}
	resp, err := p.client().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return err
	}
	var env struct {
		Success bool            `json:"success"`
		Data    json.RawMessage `json:"data"`
		Message string          `json:"message"`
		Error   string          `json:"error"`
	}
	_ = json.Unmarshal(data, &env)
	if resp.StatusCode != http.StatusOK || !env.Success {
		msg := env.Message
		if msg == "" {
			msg = env.Error
		}
		if msg == "" {
			msg = strings.TrimSpace(string(data))
			if len(msg) > 300 {
				msg = msg[:300]
			}
		}
		return fmt.Errorf("stagehand %s: HTTP %d: %s", path, resp.StatusCode, msg)
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(env.Data, out)
}

// Open starts (or reuses) key's session.
func (p *Provider) Open(ctx context.Context, key string) (deep.BrowserSession, error) {
	p.mu.Lock()
	id := p.sessions[key]
	p.mu.Unlock()
	if id == "" {
		model := p.Model
		if model == "" {
			model = "openai/gpt-5.4-mini"
		}
		var r struct {
			SessionID string `json:"sessionId"`
			Available bool   `json:"available"`
		}
		if err := p.call(ctx, "/v1/sessions/start", map[string]any{"modelName": model}, &r); err != nil {
			return nil, err
		}
		if r.SessionID == "" {
			return nil, errors.New("stagehand: no session id")
		}
		id = r.SessionID
		p.mu.Lock()
		if p.sessions == nil {
			p.sessions = map[string]string{}
		}
		p.sessions[key] = id
		p.mu.Unlock()
	}
	return &session{p: p, id: id}, nil
}

// Close ends key's session.
func (p *Provider) Close(ctx context.Context, key string) error {
	p.mu.Lock()
	id := p.sessions[key]
	delete(p.sessions, key)
	p.mu.Unlock()
	if id == "" {
		return nil
	}
	return p.call(ctx, "/v1/sessions/"+id+"/end", map[string]any{}, nil)
}

type session struct {
	p  *Provider
	id string
}

func (s *session) path(op string) string { return "/v1/sessions/" + s.id + "/" + op }

func (s *session) Navigate(ctx context.Context, url string) (string, error) {
	if err := s.p.call(ctx, s.path("navigate"), map[string]any{"url": url}, nil); err != nil {
		return "", err
	}
	return url, nil
}

func (s *session) Act(ctx context.Context, instruction string) (string, error) {
	var r struct {
		Result struct {
			Success           bool   `json:"success"`
			Message           string `json:"message"`
			ActionDescription string `json:"actionDescription"`
		} `json:"result"`
	}
	if err := s.p.call(ctx, s.path("act"), map[string]any{"input": instruction}, &r); err != nil {
		return "", err
	}
	if !r.Result.Success {
		return "", fmt.Errorf("action failed: %s", r.Result.Message)
	}
	return strings.TrimSpace(r.Result.ActionDescription + "\n" + r.Result.Message), nil
}

func (s *session) Extract(ctx context.Context, instruction string) (string, error) {
	var r struct {
		Result json.RawMessage `json:"result"`
	}
	if err := s.p.call(ctx, s.path("extract"), map[string]any{"instruction": instruction}, &r); err != nil {
		return "", err
	}
	var text string
	if json.Unmarshal(r.Result, &text) == nil {
		return text, nil
	}
	return string(r.Result), nil
}

func (s *session) Observe(ctx context.Context) (string, error) {
	var r struct {
		Result []struct {
			Selector    string `json:"selector"`
			Description string `json:"description"`
			Method      string `json:"method"`
		} `json:"result"`
	}
	if err := s.p.call(ctx, s.path("observe"), map[string]any{}, &r); err != nil {
		return "", err
	}
	var b strings.Builder
	for _, a := range r.Result {
		fmt.Fprintf(&b, "- %s", a.Description)
		if a.Method != "" {
			fmt.Fprintf(&b, " (%s)", a.Method)
		}
		b.WriteString("\n")
	}
	if b.Len() == 0 {
		return "no actionable elements found", nil
	}
	return b.String(), nil
}

// Screenshot is not offered by the Stagehand REST API.
func (s *session) Screenshot(context.Context) ([]byte, error) {
	return nil, errors.New("screenshots are not available through the Stagehand API; use browser_extract or browser_observe")
}

var _ deep.BrowserProvider = (*Provider)(nil)
