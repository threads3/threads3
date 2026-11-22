// Package vertex serves models on Google Cloud Vertex AI with Google
// credentials (Application Default Credentials): Gemini through the
// Gemini adapter (publishers/google, same wire format) and Claude through
// the Anthropic adapter (publishers/anthropic, :streamRawPredict).
package vertex

import (
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/threads3/threads3/integrations/cloudauth"
	"github.com/threads3/threads3/integrations/model/anthropic"
	"github.com/threads3/threads3/integrations/model/gemini"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// AnthropicVersion is the anthropic_version Vertex AI expects.
const AnthropicVersion = "vertex-2023-10-16"

// DefaultModel is used when no model is named.
const DefaultModel = "gemini-2.5-flash"

// Config configures a Vertex AI model.
type Config struct {
	Project string
	// Location is the region, or "global" (default).
	Location string
	// Model is a Gemini model ("gemini-2.5-pro") or a Claude model
	// ("claude-sonnet-4-5@20250929").
	Model string
	// Token authorizes requests (cloudauth.Google).
	Token      cloudauth.TokenSource
	MaxContext int
	HTTPClient *http.Client
	// Host overrides the API host (tests); default by location.
	Host string
}

// New returns the model.
func New(cfg Config) (model.Model, error) {
	if cfg.Project == "" {
		return nil, schema.Errorf(schema.CodeInvalidInput, "vertex: project not set (GOOGLE_CLOUD_PROJECT)")
	}
	if cfg.Token == nil {
		return nil, schema.Errorf(schema.CodeInvalidInput, "vertex: no credentials")
	}
	if cfg.Location == "" {
		cfg.Location = "global"
	}
	if cfg.Model == "" {
		cfg.Model = DefaultModel
	}
	host := cfg.Host
	switch {
	case host != "":
	case cfg.Location == "global":
		host = "https://aiplatform.googleapis.com"
	default:
		host = "https://" + cfg.Location + "-aiplatform.googleapis.com"
	}
	base := host + "/v1/projects/" + url.PathEscape(cfg.Project) + "/locations/" + url.PathEscape(cfg.Location) + "/publishers/"
	auth := cloudauth.Bearer(cfg.Token)
	if strings.HasPrefix(cfg.Model, "claude") {
		return anthropic.New(anthropic.Config{Model: cfg.Model, Auth: auth, ProviderName: "vertex", BodyVersion: AnthropicVersion,
			URL:        base + "anthropic/models/" + url.PathEscape(cfg.Model) + ":streamRawPredict",
			MaxContext: cfg.MaxContext, HTTPClient: cfg.HTTPClient}), nil
	}
	return gemini.New(gemini.Config{Model: cfg.Model, Auth: auth, ProviderName: "vertex", BaseURL: base + "google",
		MaxContext: cfg.MaxContext, HTTPClient: cfg.HTTPClient}), nil
}

// FromEnv builds a model from Application Default Credentials,
// GOOGLE_CLOUD_PROJECT (else the credentials' project),
// GOOGLE_CLOUD_LOCATION (default global) and VERTEX_MAX_CONTEXT.
func FromEnv(getenv func(string) string, modelName string) (model.Model, error) {
	return FromEnvWith(getenv, modelName, nil)
}

// FromEnvWith is FromEnv sending every request — token requests included
// — through client (nil = http.DefaultClient).
func FromEnvWith(getenv func(string) string, modelName string, client *http.Client) (model.Model, error) {
	ts, credProject, err := cloudauth.Google(cloudauth.GoogleConfig{Getenv: getenv, HTTPClient: client})
	if err != nil {
		return nil, schema.Wrap(err, schema.CodeInvalidInput, "vertex credentials")
	}
	cfg := Config{Project: getenv("GOOGLE_CLOUD_PROJECT"), Location: getenv("GOOGLE_CLOUD_LOCATION"), Model: modelName, Token: ts, HTTPClient: client}
	if cfg.Project == "" {
		cfg.Project = credProject
	}
	cfg.MaxContext, _ = strconv.Atoi(getenv("VERTEX_MAX_CONTEXT"))
	return New(cfg)
}
