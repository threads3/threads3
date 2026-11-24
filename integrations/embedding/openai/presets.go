package openai

import (
	"cmp"
	"fmt"
	"os"
	"strings"
)

// Ollama returns an Embedder talking to a local Ollama instance's
// OpenAI-compatible /v1/embeddings endpoint (OLLAMA_HOST, default
// http://localhost:11434; default model "nomic-embed-text").
func Ollama(model string) (*Embedder, error) {
	host := strings.TrimRight(cmp.Or(os.Getenv("OLLAMA_HOST"), "http://localhost:11434"), "/")
	if !strings.HasSuffix(host, "/v1") {
		host += "/v1"
	}
	return New(Config{
		BaseURL: host,
		Model:   cmp.Or(model, "nomic-embed-text"),
	})
}

// Gemini returns an Embedder using Google Gemini's OpenAI-compatible
// embeddings endpoint (default model "text-embedding-004").
func Gemini(apiKey, model string) (*Embedder, error) {
	key := cmp.Or(apiKey, os.Getenv("GEMINI_API_KEY"), os.Getenv("GOOGLE_API_KEY"))
	return New(Config{
		APIKey:  key,
		BaseURL: "https://generativelanguage.googleapis.com/v1beta/openai",
		Model:   cmp.Or(model, "text-embedding-004"),
	})
}

// OpenRouter returns an Embedder configured for OpenRouter's embeddings API
// with input_type support enabled.
func OpenRouter(apiKey, model string) (*Embedder, error) {
	key := cmp.Or(apiKey, os.Getenv("OPENROUTER_API_KEY"))
	return New(Config{
		APIKey:    key,
		BaseURL:   "https://openrouter.ai/api/v1",
		Model:     cmp.Or(model, "openai/text-embedding-3-small"),
		InputType: true,
	})
}

// FromEnv opens an Embedder from a "provider:model" spec (e.g.
// "openai:text-embedding-3-small", "ollama:nomic-embed-text",
// "gemini:text-embedding-004", "openrouter:openai/text-embedding-3-small").
func FromEnv(spec string) (*Embedder, error) {
	prov, model, has := strings.Cut(strings.TrimSpace(spec), ":")
	if !has {
		prov, model = "openai", prov
	}
	switch strings.ToLower(prov) {
	case "", "openai":
		return New(Config{
			APIKey:  os.Getenv("OPENAI_API_KEY"),
			BaseURL: os.Getenv("OPENAI_BASE_URL"),
			Model:   cmp.Or(model, "text-embedding-3-small"),
		})
	case "ollama":
		return Ollama(model)
	case "gemini", "google":
		return Gemini("", model)
	case "openrouter":
		return OpenRouter("", model)
	default:
		return nil, fmt.Errorf("embedding: unknown provider %q", prov)
	}
}
