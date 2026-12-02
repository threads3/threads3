package provider

import (
	"errors"
	"strings"
	"testing"

	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/model"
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
			"together", "", "", "openai", "gpt-5", false},
		{"deepseek preset", map[string]string{"DEEPSEEK_API_KEY": "d"},
			"deepseek", "", "", "openai", "deepseek-flash", false},
		{"preset never takes the OpenAI key alone", map[string]string{"OPENAI_API_KEY": "o"},
			"deepseek", "", "", "", "", true},
		{"qwen alias", map[string]string{"DASHSCOPE_API_KEY": "q"},
			"dashscope", "qwen3-max", "", "openai", "qwen3-max", false},
		{"kimi alias", map[string]string{"MOONSHOT_API_KEY": "k"},
			"moonshot", "", "", "openai", "kimi-k3.1-pro", false},
		{"glm alias", map[string]string{"ZHIPUAI_API_KEY": "z"},
			"zhipu", "", "", "openai", "glm-5.3", false},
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

func TestCompatPresets(t *testing.T) {
	spec, err := Resolve(envWith(map[string]string{"MOONSHOT_API_KEY": "k", "KIMI_MAX_CONTEXT": "65536"}), "moonshot", "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if spec.ProviderName != "kimi" || spec.BaseURL != "https://api.moonshot.cn/v1" || spec.APIKey != "k" ||
		spec.OpenAIAPI != "chat" || spec.MaxContext != 65536 || !spec.SendReasoningContent {
		t.Fatalf("kimi: %+v", spec)
	}
	m := Build(spec)
	if m.Info().Provider != "kimi" || m.Capabilities().MaxContext != 65536 {
		t.Fatalf("built: %+v %+v", m.Info(), m.Capabilities())
	}
	spec, _ = Resolve(envWith(map[string]string{"GLM_API_KEY": "g", "GLM_BASE_URL": "https://api.z.ai/api/paas/v4"}), "glm", "", "", "")
	if spec.BaseURL != "https://api.z.ai/api/paas/v4" || spec.MaxContext != 200000 {
		t.Fatalf("glm region override: %+v", spec)
	}
}

func TestCloudProviders(t *testing.T) {
	spec, err := Resolve(envWith(map[string]string{"AWS_BEARER_TOKEN_BEDROCK": "k", "AWS_REGION": "us-west-2"}), "bedrock", "amazon.nova-pro-v1:0", "", "")
	if err != nil || spec.ProviderName != "bedrock" || spec.Model != "amazon.nova-pro-v1:0" || Build(spec).Info().Provider != "bedrock" {
		t.Fatalf("bedrock: %+v %v", spec, err)
	}
	spec, err = Resolve(envWith(map[string]string{"AZURE_OPENAI_ENDPOINT": "https://r.openai.azure.com", "AZURE_OPENAI_API_KEY": "k"}), "azure", "gpt-dep", "", "")
	if err != nil || spec.Describe() != "azure/gpt-dep" {
		t.Fatalf("azure: %+v %v", spec, err)
	}
	spec, err = Resolve(envWith(map[string]string{"GOOGLE_OAUTH_ACCESS_TOKEN": "t", "GOOGLE_CLOUD_PROJECT": "p"}), "vertex", "claude-sonnet-4-5@20250929", "", "")
	if err != nil || Build(spec).Info() != (model.Info{Provider: "vertex", Model: "claude-sonnet-4-5@20250929"}) {
		t.Fatalf("vertex: %+v %v", spec, err)
	}
	if _, err := Resolve(envWith(nil), "azure", "d", "", ""); err == nil {
		t.Fatal("azure without endpoint")
	}
}

func TestSentinelErrors(t *testing.T) {
	if _, err := Resolve(envWith(nil), "", "", "", ""); !errors.Is(err, ErrNoProvider) {
		t.Fatalf("empty env: want ErrNoProvider, got %v", err)
	}
	for _, p := range []string{"anthropic", "openai", "gemini", "openrouter", "deepseek"} {
		if _, err := Resolve(envWith(nil), p, "", "", ""); !errors.Is(err, ErrMissingAPIKey) {
			t.Fatalf("provider %s: want ErrMissingAPIKey, got %v", p, err)
		}
	}
}

// A fallback provider names ITS key first in the missing-key error —
// the newcomer mistake (deep.Open("foobar:x")) must not be told only
// about OPENAI_API_KEY.
func TestFallbackProviderErrorNamesItsOwnKey(t *testing.T) {
	_, err := Resolve(envWith(nil), "foobar", "x1", "", "")
	if err == nil {
		t.Fatal("expected error")
	}
	msg := err.Error()
	if !strings.Contains(msg, "FOOBAR_API_KEY") || !strings.Contains(msg, "foobar") {
		t.Fatalf("misleading error: %s", msg)
	}
	// the builtin openai path keeps the plain message
	_, err = Resolve(envWith(nil), "openai", "x", "", "")
	if err == nil || !strings.Contains(err.Error(), "OPENAI_API_KEY not set") || strings.Contains(err.Error(), "fallback") {
		t.Fatalf("openai error changed: %v", err)
	}
}
