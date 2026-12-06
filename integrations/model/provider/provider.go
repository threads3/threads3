// Package provider resolves model providers from the environment (keys
// only from env vars) and builds their streaming clients, including
// "provider:model" strings such as "anthropic:claude-sonnet-4-5".
package provider

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"

	"github.com/threads3/threads3/integrations/model/anthropic"
	"github.com/threads3/threads3/integrations/model/gemini"
	"github.com/threads3/threads3/integrations/model/openai"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/model/catalog"
	"github.com/threads3/threads3/model/router"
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
	// HTTPClient sends every request of the built model (nil =
	// http.DefaultClient).
	HTTPClient *http.Client

	built model.Model // a registered provider's model (Register)
}

// Factory builds a model of a registered provider; getenv reads its keys.
type Factory func(getenv func(string) string, modelName string) (model.Model, error)

// Env is what a provider factory builds a model from (RegisterWith).
type Env struct {
	// Getenv reads the provider's keys and settings.
	Getenv func(string) string
	// Model is the model name ("" = the provider's default).
	Model string
	// HTTPClient sends every request (nil = http.DefaultClient).
	HTTPClient *http.Client
}

// FactoryWith builds a model of a registered provider (RegisterWith).
type FactoryWith func(Env) (model.Model, error)

var (
	regMu     sync.RWMutex
	factories = map[string]FactoryWith{}
)

// Register adds a provider name ("bedrock", "azure", ...) to Resolve,
// Parse and Open ("bedrock:anthropic.claude-…"); nil f removes it. It
// wins over the built-in presets and the OpenAI-compatible fallback.
// RegisterWith also hands the factory OpenWith's HTTP client.
func Register(name string, f Factory) {
	if f == nil {
		RegisterWith(name, nil)
		return
	}
	RegisterWith(name, func(e Env) (model.Model, error) { return f(e.Getenv, e.Model) })
}

// RegisterWith is Register for a factory taking the whole Env.
func RegisterWith(name string, f FactoryWith) {
	regMu.Lock()
	defer regMu.Unlock()
	if f == nil {
		delete(factories, strings.ToLower(name))
		return
	}
	factories[strings.ToLower(name)] = f
}

func factory(name string) FactoryWith {
	if name == "" {
		return nil
	}
	regMu.RLock()
	defer regMu.RUnlock()
	return factories[strings.ToLower(name)]
}

var autoCandidates = map[string][]string{
	"cheap": {
		"deepseek:deepseek-flash",
		"openai:gpt-5-nano",
		"gemini:gemini-2.5-flash-lite",
		"anthropic:claude-haiku-4-5",
		"qwen:qwen-flash",
		"glm:glm-4.5-flash",
	},
	"capable": {
		"anthropic:claude-sonnet-5",
		"openai:gpt-5",
		"gemini:gemini-3.1-pro-preview",
	},
}

func unionCapabilities(models []model.Model) model.Capabilities {
	var caps model.Capabilities
	for _, m := range models {
		c := m.Capabilities()
		caps.Tools = caps.Tools || c.Tools
		caps.ParallelTools = caps.ParallelTools || c.ParallelTools
		caps.Thinking = caps.Thinking || c.Thinking
		caps.Images = caps.Images || c.Images
		caps.Documents = caps.Documents || c.Documents
		caps.Audio = caps.Audio || c.Audio
		caps.Video = caps.Video || c.Video
		caps.StructuredOutput = caps.StructuredOutput || c.StructuredOutput
		// Context is a static budget input for compaction. Advertise the
		// conservative floor rather than the largest candidate's window: a
		// request routed to a smaller configured model must compact before
		// every selectable candidate stops fitting it.
		if c.MaxContext > 0 && (caps.MaxContext == 0 || c.MaxContext < caps.MaxContext) {
			caps.MaxContext = c.MaxContext
		}
		if c.MaxOutput > caps.MaxOutput {
			caps.MaxOutput = c.MaxOutput
		}
	}
	return caps
}

func buildAuto(getenv func(string) string, client *http.Client, name string) (model.Model, error) {
	candidates, ok := autoCandidates[strings.ToLower(name)]
	if !ok {
		return nil, schema.Errorf(schema.CodeInvalidInput, "unknown auto model %q", name)
	}
	resolveOne := func(_ context.Context, spec string) (model.Model, error) {
		providerName, modelName, _ := strings.Cut(spec, ":")
		resolved, err := resolve(getenv, client, providerName, modelName, "", "")
		if err != nil {
			return nil, err
		}
		return Build(resolved), nil
	}
	// The virtual model's advertised limits must describe candidates that
	// are actually configured; otherwise context management can postpone
	// compaction beyond every selectable adapter's real window. Resolution
	// is local construction only — no network request is made here.
	available := make([]string, 0, len(candidates))
	models := make([]model.Model, 0, len(candidates))
	for _, spec := range candidates {
		m, err := resolveOne(context.Background(), spec)
		if err == nil {
			available = append(available, spec)
			models = append(models, m)
		}
	}
	pool := router.Pool{
		Catalog:              catalog.DefaultCatalog(),
		Candidates:           available,
		Resolve:              resolveOne,
		Preference:           router.PreferCost,
		SkipResolutionErrors: true,
	}
	info := model.Info{Provider: "auto", Model: name}
	return router.NewVirtual(info, unionCapabilities(models), pool), nil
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
	return resolve(getenv, nil, provider, modelName, baseURL, openaiAPI)
}

func resolve(getenv func(string) string, client *http.Client, provider, modelName, baseURL, openaiAPI string) (Spec, error) {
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

	if strings.EqualFold(provider, "auto") {
		m, err := buildAuto(getenv, client, cmp.Or(modelName, "cheap"))
		if err != nil {
			return spec, err
		}
		return Spec{Kind: "registered", ProviderName: "auto", Model: cmp.Or(modelName, "cheap"), HTTPClient: client, built: m}, nil
	}
	if f := factory(provider); f != nil {
		if modelName == "" {
			modelName = getenv("THREADS3_MODEL")
		}
		m, err := f(Env{Getenv: getenv, Model: modelName, HTTPClient: client})
		if err != nil {
			return spec, err
		}
		return Spec{Kind: "registered", ProviderName: strings.ToLower(provider), Model: cmp.Or(modelName, m.Info().Model), HTTPClient: client, built: m}, nil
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
		if spec.ProviderName != "" && spec.ProviderName != "openai" {
			return spec, schema.Wrap(ErrMissingAPIKey, schema.CodeInvalidInput,
				"%s_API_KEY not set: provider %q uses the OpenAI-compatible protocol — set its key or OPENAI_API_KEY",
				envName(spec.ProviderName), spec.ProviderName)
		}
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
		return constrainCatalogModel(spec.built)
	}
	switch spec.Kind {
	case "anthropic":
		return constrainCatalogModel(anthropic.New(anthropic.Config{
			APIKey: spec.APIKey, BaseURL: spec.BaseURL, Model: spec.Model, HTTPClient: spec.HTTPClient}))
	case "gemini":
		return constrainCatalogModel(gemini.New(gemini.Config{APIKey: spec.APIKey, BaseURL: spec.BaseURL, Model: spec.Model, HTTPClient: spec.HTTPClient}))
	default:
		return constrainCatalogModel(openai.New(openai.Config{
			APIKey: spec.APIKey, BaseURL: spec.BaseURL, Model: spec.Model, HTTPClient: spec.HTTPClient,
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
		}))
	}
}

func constrainCatalogModel(m model.Model) model.Model {
	info := m.Info()
	if info.Provider == "" || info.Provider == "auto" || info.Model == "" {
		return m
	}
	entry, ok := catalog.DefaultCatalog().Lookup(info.Provider + ":" + info.Model)
	if !ok {
		return m
	}
	return catalog.Constrain(m, entry)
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

// Options customize OpenWith.
type Options struct {
	// Getenv replaces os.Getenv for keys and settings: a secrets
	// manager, per-tenant configuration, tests.
	Getenv func(string) string
	// APIKey is the provider's key, taken instead of its environment
	// variable (*_API_KEY; AWS_BEARER_TOKEN_BEDROCK for Bedrock). The spec
	// must then name one concrete provider ("openai:gpt-5"); auto virtual
	// models reject it because candidates can belong to different vendors.
	APIKey string
	// BaseURL replaces the provider's endpoint (gateways, proxies, a test
	// server).
	BaseURL string
	// HTTPClient sends every request, token requests of cloud providers
	// included (timeouts, proxies, instrumented transports); nil =
	// http.DefaultClient.
	HTTPClient *http.Client
}

// OpenWith is Open with keys, endpoint and HTTP client chosen by the
// caller instead of the process environment:
//
//	m, err := provider.OpenWith("anthropic:claude-sonnet-4-5", provider.Options{APIKey: tenant.Key, HTTPClient: client})
func OpenWith(s string, o Options) (model.Model, error) {
	name, modelName, _ := strings.Cut(strings.TrimSpace(s), ":")
	getenv := o.Getenv
	if getenv == nil {
		getenv = os.Getenv
	}
	if o.APIKey != "" {
		if strings.EqualFold(name, "auto") {
			return nil, schema.Errorf(schema.CodeInvalidInput, "provider: a single API key cannot be applied safely to auto routing; configure provider-specific keys in Getenv")
		}
		if name == "" {
			return nil, schema.Errorf(schema.CodeInvalidInput, "provider: an API key needs a provider name (e.g. \"openai:gpt-5\")")
		}
		env := getenv
		getenv = func(k string) string {
			if strings.HasSuffix(k, "_API_KEY") || k == "AWS_BEARER_TOKEN_BEDROCK" {
				return o.APIKey
			}
			return env(k)
		}
	}
	spec, err := resolve(getenv, o.HTTPClient, name, modelName, o.BaseURL, "")
	if err != nil {
		return nil, err
	}
	spec.HTTPClient = o.HTTPClient
	return Build(spec), nil
}

// Describe renders the provider for the startup line.
func (spec Spec) Describe() string {
	return fmt.Sprintf("%s/%s", spec.ProviderName, spec.Model)
}
