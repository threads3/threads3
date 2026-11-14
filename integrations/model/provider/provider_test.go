package provider

import (
	"errors"
	"testing"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
)

func envWith(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestResolveProvider(t *testing.T) {
	cases := []struct {
		name                     string
		env                      map[string]string
		provider, model, baseURL string
		wantKind, wantModel      string
		wantErr                  bool
	}{
		{"anthropic by key", map[string]string{"ANTHROPIC_API_KEY": "k"}, "", "", "",
			"anthropic", "claude-sonnet-4-5", false},
		{"openai by key", map[string]string{"OPENAI_API_KEY": "k"}, "", "", "",
			"openai", "gpt-5", false},
		{"anthropic wins both keys", map[string]string{
			"ANTHROPIC_API_KEY": "a", "OPENAI_API_KEY": "o"}, "", "", "",
			"anthropic", "claude-sonnet-4-5", false},
		{"flag overrides", map[string]string{"ANTHROPIC_API_KEY": "a",
			"OPENAI_API_KEY": "o"}, "openai", "", "", "openai", "gpt-5", false},
		{"THREADS3_PROVIDER", map[string]string{"THREADS3_PROVIDER": "openai",
			"OPENAI_API_KEY": "o"}, "", "", "", "openai", "gpt-5", false},
		{"model flag", map[string]string{"ANTHROPIC_API_KEY": "a"}, "", "claude-x", "",
			"anthropic", "claude-x", false},
		{"THREADS3_MODEL", map[string]string{"OPENAI_API_KEY": "o",
			"THREADS3_MODEL": "m-1"}, "", "", "", "openai", "m-1", false},
		{"no keys", map[string]string{}, "", "", "", "", "", true},
		{"anthropic missing key", map[string]string{}, "anthropic", "", "",
			"", "", true},
		{"openai missing key", map[string]string{}, "openai", "", "",
			"", "", true},
		{"compat provider", map[string]string{"OPENAI_API_KEY": "o"},
			"deepseek", "", "", "openai", "gpt-5", false},
		{"gemini by key", map[string]string{"GEMINI_API_KEY": "g"}, "", "", "",
			"gemini", "gemini-2.5-flash", false},
		{"google key", map[string]string{"GOOGLE_API_KEY": "g"}, "google", "gemini-2.5-pro", "",
			"gemini", "gemini-2.5-pro", false},
		{"gemini missing key", map[string]string{}, "gemini", "", "", "", "", true},
		{"ollama needs no key", map[string]string{}, "ollama", "", "", "openai", "qwen3", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			spec, err := Resolve(envWith(c.env), c.provider, c.model, c.baseURL, "")
			if c.wantErr {
				if err == nil {
					t.Fatal("want error")
				}
				return
			}
			if err != nil {
				t.Fatalf("err: %v", err)
			}
			if spec.Kind != c.wantKind || spec.Model != c.wantModel {
				t.Fatalf("got %s/%s want %s/%s",
					spec.Kind, spec.Model, c.wantKind, c.wantModel)
			}
		})
	}
}

func TestResolveBaseURL(t *testing.T) {
	spec, err := Resolve(
		envWith(map[string]string{"OPENAI_API_KEY": "o",
			"OPENAI_BASE_URL": "https://api.deepseek.com/v1"}),
		"deepseek", "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if spec.BaseURL != "https://api.deepseek.com/v1" {
		t.Fatalf("base = %q", spec.BaseURL)
	}
	if spec.ProviderName != "deepseek" {
		t.Fatalf("provider name = %q", spec.ProviderName)
	}
	if spec.OpenAIAPI != "chat" {
		t.Fatalf("openai api = %q, want chat for custom base URL", spec.OpenAIAPI)
	}
}

func TestResolveOpenAIAPI(t *testing.T) {
	env := map[string]string{"OPENAI_API_KEY": "o"}

	// Default base URL → responses.
	spec, err := Resolve(envWith(env), "openai", "", "", "")
	if err != nil || spec.OpenAIAPI != "responses" {
		t.Fatalf("default: api=%q err=%v", spec.OpenAIAPI, err)
	}
	// Flag wins.
	spec, err = Resolve(envWith(env), "openai", "", "", "chat")
	if err != nil || spec.OpenAIAPI != "chat" {
		t.Fatalf("flag: api=%q err=%v", spec.OpenAIAPI, err)
	}
	// Env var second.
	spec, err = Resolve(envWith(map[string]string{
		"OPENAI_API_KEY": "o", "THREADS3_OPENAI_API": "chat"}),
		"openai", "", "", "")
	if err != nil || spec.OpenAIAPI != "chat" {
		t.Fatalf("env: api=%q err=%v", spec.OpenAIAPI, err)
	}
	// Custom base URL → chat (compatibility).
	spec, err = Resolve(envWith(env), "openai", "",
		"http://localhost:9999/v1", "")
	if err != nil || spec.OpenAIAPI != "chat" {
		t.Fatalf("compat: api=%q err=%v", spec.OpenAIAPI, err)
	}
	// Invalid value rejected.
	if _, err = Resolve(envWith(env), "openai", "", "", "bogus"); err == nil {
		t.Fatal("want error for bogus api")
	}
}

func TestResolveOpenRouter(t *testing.T) {
	// Preset: chat API, openrouter base URL, default free model,
	// recommended headers, OPENROUTER_API_KEY preferred.
	spec, err := Resolve(envWith(map[string]string{
		"OPENROUTER_API_KEY": "ork", "OPENAI_API_KEY": "o"}),
		"openrouter", "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if spec.Kind != "openai" || spec.ProviderName != "openrouter" {
		t.Fatalf("kind=%s name=%s", spec.Kind, spec.ProviderName)
	}
	if spec.APIKey != "ork" {
		t.Fatalf("key=%q", spec.APIKey)
	}
	if spec.BaseURL != "https://openrouter.ai/api/v1" {
		t.Fatalf("base=%q", spec.BaseURL)
	}
	if spec.OpenAIAPI != "chat" {
		t.Fatalf("api=%q", spec.OpenAIAPI)
	}
	if spec.Model != "nvidia/nemotron-3-ultra-550b-a55b:free" {
		t.Fatalf("model=%q", spec.Model)
	}
	if spec.Headers["X-Title"] != "threads3" || spec.Headers["HTTP-Referer"] == "" {
		t.Fatalf("headers=%v", spec.Headers)
	}

	// Falls back to OPENAI_API_KEY; model flag wins.
	spec, err = Resolve(envWith(map[string]string{"OPENAI_API_KEY": "o"}),
		"openrouter", "m-x", "", "")
	if err != nil || spec.APIKey != "o" || spec.Model != "m-x" {
		t.Fatalf("fallback: %+v err=%v", spec, err)
	}

	// Missing both keys → error.
	if _, err = Resolve(envWith(map[string]string{}), "openrouter", "", "", ""); err == nil {
		t.Fatal("want error without keys")
	}
}

func TestPresetEndpoints(t *testing.T) {
	spec, err := Resolve(envWith(map[string]string{"OLLAMA_HOST": "gpu-box:11434"}), "ollama", "llama3.2", "", "")
	if err != nil || spec.BaseURL != "http://gpu-box:11434/v1" || spec.OpenAIAPI != "chat" || spec.APIKey == "" {
		t.Fatalf("ollama %+v %v", spec, err)
	}
	if m := Build(spec); m.Info().Provider != "ollama" || m.Capabilities().StructuredOutput {
		t.Fatalf("ollama model %+v", m.Info())
	}
	spec, err = Resolve(envWith(map[string]string{"GEMINI_API_KEY": "g"}), "gemini", "", "", "")
	if err != nil || Build(spec).Info().Provider != "gemini" || !Build(spec).Capabilities().StructuredOutput {
		t.Fatalf("gemini %+v %v", spec, err)
	}
}

// An OpenAI-compatible name reads its own key and endpoint first.
func TestCompatibleProviderOwnEnv(t *testing.T) {
	spec, err := Resolve(envWith(map[string]string{"DEEPSEEK_API_KEY": "dk", "DEEPSEEK_BASE_URL": "https://api.deepseek.com/v1", "OPENAI_API_KEY": "ok"}), "deepseek", "deepseek-chat", "", "")
	if err != nil || spec.APIKey != "dk" || spec.BaseURL != "https://api.deepseek.com/v1" || spec.OpenAIAPI != "chat" {
		t.Fatalf("%+v %v", spec, err)
	}
	spec, err = Resolve(envWith(map[string]string{"OPENAI_API_KEY": "ok", "OPENAI_BASE_URL": "https://x/v1"}), "deepseek", "m", "", "")
	if err != nil || spec.APIKey != "ok" || spec.BaseURL != "https://x/v1" {
		t.Fatalf("fallback: %+v %v", spec, err)
	}
}

// A registered provider resolves through its factory everywhere.
func TestRegisteredProvider(t *testing.T) {
	Register("acme", func(getenv func(string) string, m string) (model.Model, error) {
		if getenv("ACME_KEY") == "" {
			return nil, errors.New("ACME_KEY not set")
		}
		return fake.New(fake.Config{}), nil
	})
	defer Register("acme", nil)
	if _, err := Resolve(envWith(nil), "acme", "x", "", ""); err == nil {
		t.Fatal("factory error not reported")
	}
	spec, err := Resolve(envWith(map[string]string{"ACME_KEY": "k"}), "acme", "x", "", "")
	if err != nil || spec.Kind != "registered" || Build(spec) == nil || spec.Describe() != "acme/x" {
		t.Fatalf("%+v %v", spec, err)
	}
}
