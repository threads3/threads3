// Package provider resolves model providers from the environment (keys
// only from env vars) and builds their streaming clients, including
// "provider:model" strings such as "anthropic:claude-sonnet-4-5".
package provider

import (
	"cmp"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"

	"github.com/threads3/threads3/integrations/model/anthropic"
	"github.com/threads3/threads3/integrations/model/gemini"
	"github.com/threads3/threads3/integrations/model/openai"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

var (
	// ErrNoProvider reports that no provider was specified and no provider
	// API key environment variable was set.
	ErrNoProvider = errors.New("provider not configured")
	// ErrMissingAPIKey reports that the selected provider requires an API
	// key environment variable that is not set.
	ErrMissingAPIKey = errors.New("missing API key")
)

// Spec is the resolved provider/model endpoint selection.
type Spec struct {
	// Kind is "anthropic", "openai" or "gemini" (the wire protocol); a
	// custom --provider name uses the openai protocol with ProviderName
	// set (ollama is such a preset, on its local OpenAI endpoint).
	Kind         string
	ProviderName string
	Model        string
	APIKey       string
	BaseURL      string
	// OpenAIAPI is "chat" or "responses" (Kind == "openai" only).
	OpenAIAPI string
	// Headers are extra request headers (openrouter preset).
	Headers map[string]string
	// MaxContext is the context window (0 = the adapter's default);
	// SendReasoningContent sends thinking back as reasoning_content
	// (OpenAI-compatible vendor presets).
	MaxContext           int
	SendReasoningContent bool

	built model.Model // a registered provider's model (Register)
}

// Factory builds a model of a registered provider; getenv reads its keys.
type Factory func(getenv func(string) string, modelName string) (model.Model, error)

var (
	regMu     sync.RWMutex
	factories = map[string]Factory{}
)

// Register adds a provider name ("bedrock", "azure", ...) to Resolve,
// Parse and Open ("bedrock:anthropic.claude-…"); nil f removes it. It
// wins over the built-in presets and the OpenAI-compatible fallback.
func Register(name string, f Factory) {
	regMu.Lock()
	defer regMu.Unlock()
	if f == nil {
		delete(factories, strings.ToLower(name))
		return
	}
	factories[strings.ToLower(name)] = f
}

func factory(name string) Factory {
	if name == "" {
		return nil
	}
	regMu.RLock()
	defer regMu.RUnlock()
	return factories[strings.ToLower(name)]
}

// defaultModels per protocol / preset.
var defaultModels = map[string]string{
	"anthropic":  "claude-sonnet-4-5",
	"openai":     "gpt-5",
	"openrouter": "nvidia/nemotron-3-ultra-550b-a55b:free",
	"gemini":     "gemini-2.5-flash",
	"ollama":     "qwen3",
}

// Resolve picks the provider: --provider / THREADS3_PROVIDER, else
// anthropic when ANTHROPIC_API_KEY is set, else openai when
// OPENAI_API_KEY is set, else gemini when GEMINI_API_KEY (or
// GOOGLE_API_KEY) is set. Unknown provider names fall back to the
// OpenAI-compatible protocol (for deepseek etc.); "ollama" is the local
// Ollama server (OLLAMA_HOST, default http://localhost:11434; no key).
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
	case getenv("GEMINI_API_KEY") != "" || getenv("GOOGLE_API_KEY") != "":
		provider = "gemini"
	default:
		return spec, schema.Wrap(ErrNoProvider, schema.CodeInvalidInput,
			"no provider: set ANTHROPIC_API_KEY, OPENAI_API_KEY or GEMINI_API_KEY, or use --provider")
	}

	if f := factory(provider); f != nil {
		if modelName == "" {
			modelName = getenv("THREADS3_MODEL")
		}
		m, err := f(getenv, modelName)
		if err != nil {
			return spec, err
		}
		return Spec{Kind: "registered", ProviderName: strings.ToLower(provider), Model: cmp.Or(modelName, m.Info().Model), built: m}, nil
	}
	switch provider {
	case "anthropic", "claude":
		spec.Kind = "anthropic"
		spec.ProviderName = "anthropic"
		spec.APIKey = getenv("ANTHROPIC_API_KEY")
		if spec.APIKey == "" {
			return spec, schema.Wrap(ErrMissingAPIKey, schema.CodeInvalidInput, "ANTHROPIC_API_KEY not set")
		}
	case "openai":
		spec.Kind = "openai"
		spec.ProviderName = "openai"
		spec.APIKey = getenv("OPENAI_API_KEY")
	case "gemini", "google":
		spec.Kind = "gemini"
		spec.ProviderName = "gemini"
		spec.APIKey = getenv("GEMINI_API_KEY")
		if spec.APIKey == "" {
			spec.APIKey = getenv("GOOGLE_API_KEY")
		}
		if spec.APIKey == "" {
			return spec, schema.Wrap(ErrMissingAPIKey, schema.CodeInvalidInput, "GEMINI_API_KEY not set")
		}
	case "ollama":
		spec.Kind = "openai"
		spec.ProviderName = "ollama"
		spec.APIKey = "ollama" // the local server takes any key
		host := strings.TrimSuffix(getenv("OLLAMA_HOST"), "/")
		switch {
		case host == "":
			host = "http://localhost:11434"
		case !strings.Contains(host, "://"):
			host = "http://" + host
		}
		spec.BaseURL = host + "/v1"
	case "openrouter":
		spec.Kind = "openai"
		spec.ProviderName = "openrouter"
		spec.APIKey = getenv("OPENROUTER_API_KEY")
		if spec.APIKey == "" {
			spec.APIKey = getenv("OPENAI_API_KEY")
		}
		if spec.APIKey == "" {
			return spec, schema.Wrap(ErrMissingAPIKey, schema.CodeInvalidInput,
				"OPENROUTER_API_KEY not set")
		}
		spec.Headers = map[string]string{
			"HTTP-Referer": "https://github.com/threads3/threads3",
			"X-Title":      "threads3",
		}
	default: // OpenAI-compatible service, e.g. --provider together
		if p, ok := compatPresets[strings.ToLower(provider)]; ok {
			if err := resolvePreset(getenv, &spec, p); err != nil {
				return spec, err
			}
			break
		}
		spec.Kind = "openai"
		spec.ProviderName = provider
		// its own <NAME>_API_KEY / <NAME>_BASE_URL first, then OpenAI's
		env := envName(provider)
		if spec.APIKey = getenv(env + "_API_KEY"); spec.APIKey == "" {
			spec.APIKey = getenv("OPENAI_API_KEY")
		}
		spec.BaseURL = getenv(env + "_BASE_URL")
	}
	if spec.Kind == "openai" && spec.APIKey == "" {
		return spec, schema.Wrap(ErrMissingAPIKey, schema.CodeInvalidInput, "OPENAI_API_KEY not set")
	}

	spec.Model = modelName
	if spec.Model == "" {
		spec.Model = getenv("THREADS3_MODEL")
	}
	if p, ok := compatPresets[spec.ProviderName]; ok && spec.Model == "" {
		spec.Model = p.model
	}
	if spec.Model == "" {
		spec.Model = defaultModels[spec.ProviderName]
	}
	if spec.Model == "" {
		spec.Model = defaultModels[spec.Kind]
	}
	if baseURL != "" {
		spec.BaseURL = baseURL
	}
	if spec.BaseURL == "" && spec.Kind == "gemini" {
		spec.BaseURL = getenv("GEMINI_BASE_URL")
	}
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

// resolvePreset fills spec for an OpenAI-compatible vendor preset: its
// own key (an OpenAI key goes to the vendor only when OPENAI_BASE_URL
// points there too), <NAME>_BASE_URL or the vendor endpoint,
// <NAME>_MAX_CONTEXT or the preset window.
func resolvePreset(getenv func(string) string, spec *Spec, p compatPreset) error {
	spec.Kind, spec.ProviderName, spec.SendReasoningContent = "openai", p.name, p.reasoning
	env := envName(p.name)
	for _, k := range p.keys {
		if spec.APIKey = getenv(k); spec.APIKey != "" {
			break
		}
	}
	spec.BaseURL = getenv(env + "_BASE_URL")
	if spec.APIKey == "" && getenv("OPENAI_BASE_URL") != "" {
		spec.APIKey = getenv("OPENAI_API_KEY")
		spec.BaseURL = cmp.Or(spec.BaseURL, getenv("OPENAI_BASE_URL"))
	}
	if spec.APIKey == "" {
		return schema.Wrap(ErrMissingAPIKey, schema.CodeInvalidInput, "%s not set", p.keys[0])
	}
	spec.BaseURL = cmp.Or(spec.BaseURL, p.baseURL)
	spec.MaxContext = p.context
	if n, err := strconv.Atoi(getenv(env + "_MAX_CONTEXT")); err == nil && n > 0 {
		spec.MaxContext = n
	}
	return nil
}

// envName is a provider name as an environment variable prefix.
func envName(provider string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z':
			return r - 'a' + 'A'
		case r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			return r
		}
		return '_'
	}, provider)
}

// Build constructs the streaming client for the resolved provider.
func Build(spec Spec) model.Model {
	if spec.built != nil {
		return spec.built
	}
	switch spec.Kind {
	case "anthropic":
		return anthropic.New(anthropic.Config{
			APIKey: spec.APIKey, BaseURL: spec.BaseURL, Model: spec.Model})
	case "gemini":
		return gemini.New(gemini.Config{APIKey: spec.APIKey, BaseURL: spec.BaseURL, Model: spec.Model})
	default:
		return openai.New(openai.Config{
			APIKey: spec.APIKey, BaseURL: spec.BaseURL, Model: spec.Model,
			ProviderName: spec.ProviderName, API: spec.OpenAIAPI,
			Headers: spec.Headers, MaxContext: spec.MaxContext,
			SendReasoningContent: spec.SendReasoningContent,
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
// "openai:gpt-5", "gemini:gemini-2.5-pro", "ollama:llama3.2",
// "openrouter:vendor/model", "deepseek:deepseek-chat" via the
// OpenAI-compatible protocol), "provider" alone (its default model) or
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
