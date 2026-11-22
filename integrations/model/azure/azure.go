// Package azure serves Azure OpenAI / Azure AI Foundry deployments through
// the OpenAI adapter on Azure's v1 API ({endpoint}/openai/v1, the
// deployment name as the model): api-key or Entra ID authentication.
package azure

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/threads3/threads3/integrations/cloudauth"
	"github.com/threads3/threads3/integrations/model/openai"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// Config configures an Azure OpenAI deployment.
type Config struct {
	// Endpoint is the resource endpoint, e.g.
	// https://<resource>.openai.azure.com (…/openai/v1 is appended unless
	// present).
	Endpoint string
	// Deployment is the deployment name (sent as the model).
	Deployment string
	// APIKey is sent as the api-key header; without it Credential (Entra
	// ID) authorizes with a bearer token.
	APIKey     string
	Credential cloudauth.TokenSource
	// API is "responses" (default) or "chat".
	API string
	// MaxContext is the deployment's context window (default 128000).
	MaxContext int
	HTTPClient *http.Client
}

// New returns the deployment as a model.
func New(cfg Config) (model.Model, error) {
	if cfg.Endpoint == "" || cfg.Deployment == "" {
		return nil, schema.Errorf(schema.CodeInvalidInput, "azure: endpoint and deployment are required")
	}
	var auth model.Authorizer
	switch {
	case cfg.APIKey != "":
		auth = cloudauth.Header("api-key", cfg.APIKey)
	case cfg.Credential != nil:
		auth = cloudauth.Bearer(cfg.Credential)
	default:
		return nil, schema.Errorf(schema.CodeInvalidInput, "azure: AZURE_OPENAI_API_KEY or Entra ID credentials (AZURE_TENANT_ID, AZURE_CLIENT_ID, AZURE_CLIENT_SECRET) required")
	}
	base := strings.TrimSuffix(cfg.Endpoint, "/")
	if !strings.HasSuffix(base, "/openai/v1") {
		base += "/openai/v1"
	}
	if cfg.API == "" {
		cfg.API = "responses"
	}
	return openai.New(openai.Config{BaseURL: base, Model: cfg.Deployment, Auth: auth, ProviderName: "azure",
		API: cfg.API, MaxContext: cfg.MaxContext, HTTPClient: cfg.HTTPClient,
		StructuredOutput: cfg.API == "chat"}), nil
}

// FromEnv builds a deployment from AZURE_OPENAI_ENDPOINT,
// AZURE_OPENAI_API_KEY (or AZURE_TENANT_ID / AZURE_CLIENT_ID /
// AZURE_CLIENT_SECRET), AZURE_OPENAI_API, AZURE_OPENAI_MAX_CONTEXT;
// deployment "" = AZURE_OPENAI_DEPLOYMENT.
func FromEnv(getenv func(string) string, deployment string) (model.Model, error) {
	return FromEnvWith(getenv, deployment, nil)
}

// FromEnvWith is FromEnv sending every request — token requests included
// — through client (nil = http.DefaultClient).
func FromEnvWith(getenv func(string) string, deployment string, client *http.Client) (model.Model, error) {
	if deployment == "" {
		deployment = getenv("AZURE_OPENAI_DEPLOYMENT")
	}
	cfg := Config{Endpoint: getenv("AZURE_OPENAI_ENDPOINT"), Deployment: deployment,
		APIKey: getenv("AZURE_OPENAI_API_KEY"), API: getenv("AZURE_OPENAI_API"), HTTPClient: client}
	if cfg.Endpoint == "" {
		return nil, schema.Errorf(schema.CodeInvalidInput, "AZURE_OPENAI_ENDPOINT not set")
	}
	if cfg.Deployment == "" {
		return nil, schema.Errorf(schema.CodeInvalidInput, "azure: no deployment (azure:<deployment> or AZURE_OPENAI_DEPLOYMENT)")
	}
	if t, id, sec := getenv("AZURE_TENANT_ID"), getenv("AZURE_CLIENT_ID"), getenv("AZURE_CLIENT_SECRET"); cfg.APIKey == "" && t != "" && id != "" && sec != "" {
		cfg.Credential = cloudauth.AzureClientCredentials(t, id, sec, getenv("AZURE_AUTHORITY_HOST"), client)
	}
	cfg.MaxContext, _ = strconv.Atoi(getenv("AZURE_OPENAI_MAX_CONTEXT"))
	return New(cfg)
}
