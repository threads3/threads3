// Package provider resolves model providers from the environment (keys
// only from env vars) and builds their streaming clients, including
// "provider:model" strings such as "anthropic:claude-sonnet-4-5".
package provider

import (
	"fmt"
	"os"
	"strings"

	"github.com/threads3/framework/integrations/model/anthropic"
	"github.com/threads3/framework/integrations/model/openai"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
)

// Spec is the resolved provider/model endpoint selection.
type Spec struct {
	// Kind is "anthropic" or "openai" (the wire protocol); a custom
	// --provider name uses the openai protocol with ProviderName set.
	Kind         string
	ProviderName string
	Model        string
	APIKey       string
	BaseURL      string
	// OpenAIAPI is "chat" or "responses" (Kind == "openai" only).
	OpenAIAPI string
	// Headers are extra request headers (openrouter preset).
	Headers map[string]string
}

// defaultModels per protocol / preset.
var defaultModels = map[string]string{
	"anthropic":  "claude-sonnet-4-5",
	"openai":     "gpt-5",
	"openrouter": "nvidia/nemotron-3-ultra-550b-a55b:free",
}

// Resolve picks the provider: --provider / THREADS3_PROVIDER, else
// anthropic when ANTHROPIC_API_KEY is set, else openai when
// OPENAI_API_KEY is set. Unknown provider names fall back to the
// OpenAI-compatible protocol (for deepseek etc.).
func Resolve(getenv func(string) string, provider, modelName, baseURL, openaiAPI string) (Spec, error) {
	var spec Spec
	switch {
	case provider != "":
		// explicit flag/env wins
	case getenv("THREADS3_PROVIDER") != "":
		provider = getenv("THREADS3_PROVIDER")
	case getenv("ANTHROPIC_API_KEY") != "":
		provider = "anthropic"
	case getenv("OPENAI_API_KEY") != "":
		provider = "openai"
	default:
		return spec, schema.Errorf(schema.CodeInvalidInput,
			"no provider: set ANTHROPIC_API_KEY or OPENAI_API_KEY, or use --provider")
	}

	switch provider {
	case "anthropic", "claude":
		spec.Kind = "anthropic"
		spec.ProviderName = "anthropic"
		spec.APIKey = getenv("ANTHROPIC_API_KEY")
		if spec.APIKey == "" {
			return spec, schema.Errorf(schema.CodeInvalidInput, "ANTHROPIC_API_KEY not set")
		}
	case "openai":
		spec.Kind = "openai"
		spec.ProviderName = "openai"
		spec.APIKey = getenv("OPENAI_API_KEY")
	case "openrouter":
		spec.Kind = "openai"
		spec.ProviderName = "openrouter"
		spec.APIKey = getenv("OPENROUTER_API_KEY")
		if spec.APIKey == "" {
			spec.APIKey = getenv("OPENAI_API_KEY")
		}
		if spec.APIKey == "" {
			return spec, schema.Errorf(schema.CodeInvalidInput,
				"OPENROUTER_API_KEY not set")
		}
		spec.Headers = map[string]string{
			"HTTP-Referer": "https://github.com/threads3/framework",
			"X-Title":      "threads3",
		}
	default: // OpenAI-compatible service, e.g. --provider deepseek
		spec.Kind = "openai"
		spec.ProviderName = provider
		spec.APIKey = getenv("OPENAI_API_KEY")
	}
	if spec.Kind == "openai" && spec.APIKey == "" {
		return spec, schema.Errorf(schema.CodeInvalidInput, "OPENAI_API_KEY not set")
	}

	spec.Model = modelName
	if spec.Model == "" {
		spec.Model = getenv("THREADS3_MODEL")
	}
	if spec.Model == "" {
		spec.Model = defaultModels[spec.ProviderName]
	}
	if spec.Model == "" {
		spec.Model = defaultModels[spec.Kind]
	}
	spec.BaseURL = baseURL
	if spec.BaseURL == "" && spec.Kind == "openai" {
		spec.BaseURL = getenv("OPENAI_BASE_URL")
	}
	if spec.BaseURL == "" && spec.ProviderName == "openrouter" {
		spec.BaseURL = "https://openrouter.ai/api/v1"
	}
	if spec.Kind == "openai" {
		spec.OpenAIAPI = openaiAPI
		if spec.OpenAIAPI == "" {
			spec.OpenAIAPI = getenv("THREADS3_OPENAI_API")
		}
		if spec.OpenAIAPI == "" {
			switch {
			case spec.ProviderName == "openrouter":
				spec.OpenAIAPI = "chat"
			case spec.BaseURL == "" ||
				spec.BaseURL == "https://api.openai.com/v1":
				// The Responses API is the default for OpenAI
				// itself; compatibility services get Chat
				// Completions.
				spec.OpenAIAPI = "responses"
			default:
				spec.OpenAIAPI = "chat"
			}
		}
		switch spec.OpenAIAPI {
		case "chat", "responses":
		default:
			return spec, schema.Errorf(schema.CodeInvalidInput,
				"invalid --openai-api %q (want chat|responses)", spec.OpenAIAPI)
		}
	}
	return spec, nil
}

// Build constructs the streaming client for the resolved provider.
func Build(spec Spec) model.Model {
	switch spec.Kind {
	case "anthropic":
		return anthropic.New(anthropic.Config{
			APIKey: spec.APIKey, BaseURL: spec.BaseURL, Model: spec.Model})
	default:
		return openai.New(openai.Config{
			APIKey: spec.APIKey, BaseURL: spec.BaseURL, Model: spec.Model,
			ProviderName: spec.ProviderName, API: spec.OpenAIAPI,
			Headers: spec.Headers,
			// native JSON-schema replies: the official chat endpoint only
			// (compatible providers often reject response_format)
			StructuredOutput: spec.Kind == "openai" && spec.OpenAIAPI == "chat" &&
				(spec.BaseURL == "" || strings.Contains(spec.BaseURL, "api.openai.com")),
			// PDF "file" parts: OpenAI itself and OpenRouter (which parses
			// PDFs for any model); other compatible endpoints get a note
			Documents: (spec.Kind == "openai" && (spec.BaseURL == "" || strings.Contains(spec.BaseURL, "api.openai.com"))) ||
				spec.Kind == "openrouter" || strings.Contains(spec.BaseURL, "openrouter.ai"),
		})
	}
}

// Parse resolves "provider:model" ("anthropic:claude-sonnet-4-5",
// "openai:gpt-5", "openrouter:vendor/model", "deepseek:deepseek-chat" via
// the OpenAI-compatible protocol), "provider" alone (its default model) or
// "" (the provider picked from the environment). Keys come from env vars.
func Parse(s string) (Spec, error) {
	name, modelName, _ := strings.Cut(strings.TrimSpace(s), ":")
	return Resolve(os.Getenv, name, modelName, "", "")
}

// Open is Parse + Build.
func Open(s string) (model.Model, error) {
	spec, err := Parse(s)
	if err != nil {
		return nil, err
	}
	return Build(spec), nil
}

// Describe renders the provider for the startup line.
func (spec Spec) Describe() string {
	return fmt.Sprintf("%s/%s", spec.ProviderName, spec.Model)
}
