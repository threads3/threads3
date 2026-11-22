package provider

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

type countingTransport struct{ n atomic.Int32 }

func (c *countingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	c.n.Add(1)
	return http.DefaultTransport.RoundTrip(r)
}

// OpenWith takes the key, endpoint and HTTP client from the caller: the
// process environment is never read.
func TestOpenWithKeyEndpointAndClient(t *testing.T) {
	for _, name := range []string{"openai", "anthropic", "gemini", "deepseek"} {
		t.Run(name, func(t *testing.T) {
			var auth atomic.Value
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				auth.Store(r.Header.Get("Authorization") + r.Header.Get("X-Api-Key") + r.Header.Get("X-Goog-Api-Key"))
				http.Error(w, "no", http.StatusBadRequest)
			}))
			defer srv.Close()
			tr := &countingTransport{}
			m, err := OpenWith(name+":test-model", Options{
				Getenv: envWith(nil), APIKey: "tenant-key", BaseURL: srv.URL, HTTPClient: &http.Client{Transport: tr}})
			if err != nil {
				t.Fatal(err)
			}
			if m.Info().Model != "test-model" {
				t.Fatalf("model = %q", m.Info().Model)
			}
			if st, err := m.Stream(context.Background(), &model.Request{Messages: []schema.Message{{Role: schema.RoleUser,
				Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}}}); err == nil {
				_, _ = model.Collect(st, nil)
			}
			if tr.n.Load() == 0 {
				t.Fatal("the HTTP client was not used")
			}
			if got, _ := auth.Load().(string); !strings.Contains(got, "tenant-key") {
				t.Fatalf("credentials sent = %q", got)
			}
		})
	}
}

func TestOpenWithNeedsAProviderForAKey(t *testing.T) {
	if _, err := OpenWith("", Options{APIKey: "k", Getenv: envWith(nil)}); err == nil {
		t.Fatal("an API key without a provider name was accepted")
	}
	if _, err := OpenWith("anthropic", Options{Getenv: envWith(map[string]string{"ANTHROPIC_API_KEY": "k"})}); err != nil {
		t.Fatalf("Getenv: %v", err)
	}
}

func TestRegisteredFactoryGetsTheClient(t *testing.T) {
	client := &http.Client{}
	var got Env
	RegisterWith("t3-client-test", func(e Env) (model.Model, error) {
		got = e
		return fake.New(fake.Config{}), nil
	})
	defer RegisterWith("t3-client-test", nil)
	if _, err := OpenWith("t3-client-test:m1", Options{HTTPClient: client, Getenv: envWith(map[string]string{"X": "y"})}); err != nil {
		t.Fatal(err)
	}
	if got.HTTPClient != client || got.Model != "m1" || got.Getenv("X") != "y" {
		t.Fatalf("env = %+v", got)
	}
}
