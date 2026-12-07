// Package openai is an embeddings client for OpenAI's /v1/embeddings and
// compatible services (OpenRouter, DashScope, Jina, TEI, Ollama, vLLM …),
// stdlib only: text and image inputs, input_type, batching, retries on
// 429/5xx (Retry-After honoured). It implements kv.Embedder, so it
// plugs into the kv store, deep agents' long-term memory and package
// rag; the platform knowledge base embeds through it.
package openai

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Config configures the client.
type Config struct {
	APIKey  string
	BaseURL string // defaults to https://api.openai.com/v1
	Model   string // e.g. text-embedding-3-small
	// Dimensions asks for shorter vectors (text-embedding-3 models); 0 = the model's.
	Dimensions int
	// BatchSize bounds the inputs per request (default 64).
	BatchSize int
	// InputType sends input_type (search_document / search_query) with
	// EmbedAs: OpenRouter and similar.
	InputType bool
	// ImageFormat is how EmbedImages sends an image: "image" —
	// {"image": "data:…"} (jina-clip and compatible servers, the default)
	// or "image_url" — {"type":"image_url","image_url":{"url":"data:…"}}.
	ImageFormat string
	// Normalize scales every vector to unit length (cosine = dot product).
	Normalize bool
	// Retries on 429 / 5xx / network errors (default 3; negative = none).
	Retries int
	// HTTPClient defaults to http.DefaultClient.
	HTTPClient *http.Client
	// Sleep waits between retries (tests replace it; default time.Sleep).
	Sleep func(time.Duration)
}

// Image is an image input of EmbedImages.
type Image struct {
	Mime string
	Data []byte
}

// Embedder embeds through the configured endpoint.
type Embedder struct {
	cfg Config
	mu  sync.RWMutex
	dim int
}

// New returns an embedder; Model is required.
func New(cfg Config) (*Embedder, error) {
	if cfg.Model == "" {
		return nil, fmt.Errorf("embedding: model required")
	}
	if cfg.BaseURL == "" {
		cfg.BaseURL = "https://api.openai.com/v1"
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 64
	}
	if cfg.Retries == 0 {
		cfg.Retries = 3
	} else if cfg.Retries < 0 {
		cfg.Retries = 0
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = http.DefaultClient
	}
	if cfg.Sleep == nil {
		cfg.Sleep = time.Sleep
	}
	return &Embedder{cfg: cfg}, nil
}

// Model is the embedding model id.
func (e *Embedder) Model() string { return e.cfg.Model }

// Dim returns the configured dimension, or the dimension observed in the
// first embedding response. Component pipelines should configure Dimensions
// explicitly; it is zero until either is known.
func (e *Embedder) Dim() int {
	if e.cfg.Dimensions > 0 {
		return e.cfg.Dimensions
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.dim
}

// Embed returns one vector per text, in order (kv.Embedder).
func (e *Embedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	return e.EmbedAs(ctx, texts, "")
}

// EmbedAs embeds texts as documents or queries (kind "search_document" /
// "search_query", sent as input_type when Config.InputType; "" = none).
func (e *Embedder) EmbedAs(ctx context.Context, texts []string, kind string) ([][]float32, error) {
	out := make([][]float32, 0, len(texts))
	for start := 0; start < len(texts); start += e.cfg.BatchSize {
		end := min(start+e.cfg.BatchSize, len(texts))
		vs, err := e.batch(ctx, texts[start:end], end-start, kind)
		if err != nil {
			return nil, err
		}
		out = append(out, vs...)
	}
	return out, nil
}

// EmbedImages embeds images with a multimodal model (as documents).
func (e *Embedder) EmbedImages(ctx context.Context, imgs []Image) ([][]float32, error) {
	in := make([]any, len(imgs))
	for i, img := range imgs {
		url := "data:" + img.Mime + ";base64," + base64.StdEncoding.EncodeToString(img.Data)
		if e.cfg.ImageFormat == "image_url" {
			in[i] = map[string]any{"type": "image_url", "image_url": map[string]string{"url": url}}
		} else {
			in[i] = map[string]string{"image": url}
		}
	}
	return e.batch(ctx, in, len(imgs), "search_document")
}

func (e *Embedder) batch(ctx context.Context, input any, n int, kind string) ([][]float32, error) {
	body := map[string]any{"model": e.cfg.Model, "input": input, "encoding_format": "float"}
	if e.cfg.Dimensions > 0 {
		body["dimensions"] = e.cfg.Dimensions
	}
	if e.cfg.InputType && kind != "" {
		body["input_type"] = kind
	}
	payload, _ := json.Marshal(body)
	var lastErr error
	for attempt := 0; attempt <= e.cfg.Retries; attempt++ {
		if attempt > 0 {
			delay := time.Duration(1<<uint(attempt-1)) * 500 * time.Millisecond
			var h *httpErr
			if errors.As(lastErr, &h) && h.after > 0 {
				delay = h.after
			}
			e.cfg.Sleep(delay)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.cfg.BaseURL+"/embeddings", bytes.NewReader(payload))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		if e.cfg.APIKey != "" {
			req.Header.Set("Authorization", "Bearer "+e.cfg.APIKey)
		}
		resp, err := e.cfg.HTTPClient.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			lastErr = err
			continue
		}
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<20))
		resp.Body.Close()
		if resp.StatusCode == 429 || resp.StatusCode >= 500 {
			lastErr = &httpErr{status: resp.StatusCode, after: parseRetryAfter(resp.Header.Get("Retry-After")), body: string(b)}
			continue
		}
		if resp.StatusCode/100 != 2 {
			return nil, fmt.Errorf("embedding request failed: HTTP %d %s", resp.StatusCode, clip(string(b), 200))
		}
		var r struct {
			Data []struct {
				Index     int       `json:"index"`
				Embedding []float32 `json:"embedding"`
			} `json:"data"`
		}
		if err := json.Unmarshal(b, &r); err != nil || len(r.Data) != n {
			return nil, fmt.Errorf("embedding response is malformed (%d vectors for %d inputs)", len(r.Data), n)
		}
		sort.Slice(r.Data, func(i, j int) bool { return r.Data[i].Index < r.Data[j].Index })
		out := make([][]float32, n)
		for i, d := range r.Data {
			if d.Index != i {
				return nil, fmt.Errorf("embedding response is malformed (bad index %d)", d.Index)
			}
			if len(d.Embedding) == 0 {
				return nil, fmt.Errorf("embedding response has an empty vector")
			}
			out[i] = d.Embedding
			e.mu.Lock()
			if e.dim == 0 {
				e.dim = len(d.Embedding)
			}
			e.mu.Unlock()
			if e.cfg.Normalize {
				out[i] = normalize(d.Embedding)
			}
		}
		return out, nil
	}
	return nil, fmt.Errorf("embedding request failed after retries: %v", lastErr)
}

type httpErr struct {
	status int
	after  time.Duration
	body   string
}

func (e *httpErr) Error() string { return fmt.Sprintf("HTTP %d %s", e.status, clip(e.body, 120)) }

func parseRetryAfter(v string) time.Duration {
	if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && n >= 0 {
		return time.Duration(min(n, 60)) * time.Second
	}
	return 0
}

func clip(s string, n int) string {
	if len(s) > n {
		return s[:n] + "…"
	}
	return s
}

func normalize(v []float32) []float32 {
	var sum float64
	for _, x := range v {
		sum += float64(x) * float64(x)
	}
	if sum == 0 {
		return v
	}
	inv := float32(1 / math.Sqrt(sum))
	out := make([]float32, len(v))
	for i, x := range v {
		out[i] = x * inv
	}
	return out
}
