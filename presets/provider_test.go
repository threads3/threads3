package presets

import "testing"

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
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			spec, err := ResolveProvider(envWith(c.env), c.provider, c.model, c.baseURL, "")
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
	spec, err := ResolveProvider(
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
	spec, err := ResolveProvider(envWith(env), "openai", "", "", "")
	if err != nil || spec.OpenAIAPI != "responses" {
		t.Fatalf("default: api=%q err=%v", spec.OpenAIAPI, err)
	}
	// Flag wins.
	spec, err = ResolveProvider(envWith(env), "openai", "", "", "chat")
	if err != nil || spec.OpenAIAPI != "chat" {
		t.Fatalf("flag: api=%q err=%v", spec.OpenAIAPI, err)
	}
	// Env var second.
	spec, err = ResolveProvider(envWith(map[string]string{
		"OPENAI_API_KEY": "o", "THREADS3_OPENAI_API": "chat"}),
		"openai", "", "", "")
	if err != nil || spec.OpenAIAPI != "chat" {
		t.Fatalf("env: api=%q err=%v", spec.OpenAIAPI, err)
	}
	// Custom base URL → chat (compatibility).
	spec, err = ResolveProvider(envWith(env), "openai", "",
		"http://localhost:9999/v1", "")
	if err != nil || spec.OpenAIAPI != "chat" {
		t.Fatalf("compat: api=%q err=%v", spec.OpenAIAPI, err)
	}
	// Invalid value rejected.
	if _, err = ResolveProvider(envWith(env), "openai", "", "", "bogus"); err == nil {
		t.Fatal("want error for bogus api")
	}
}

func TestResolveOpenRouter(t *testing.T) {
	// Preset: chat API, openrouter base URL, default free model,
	// recommended headers, OPENROUTER_API_KEY preferred.
	spec, err := ResolveProvider(envWith(map[string]string{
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
	spec, err = ResolveProvider(envWith(map[string]string{"OPENAI_API_KEY": "o"}),
		"openrouter", "m-x", "", "")
	if err != nil || spec.APIKey != "o" || spec.Model != "m-x" {
		t.Fatalf("fallback: %+v err=%v", spec, err)
	}

	// Missing both keys → error.
	if _, err = ResolveProvider(envWith(map[string]string{}), "openrouter", "", "", ""); err == nil {
		t.Fatal("want error without keys")
	}
}
