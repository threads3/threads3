package presets

import (
	"github.com/threads3/framework/integrations/model/provider"
	"github.com/threads3/framework/model"
)

// ProviderSpec is the resolved provider/model endpoint selection (see
// integrations/model/provider).
type ProviderSpec = provider.Spec

// ResolveProvider is provider.Resolve.
func ResolveProvider(getenv func(string) string, providerName, modelName, baseURL, openaiAPI string) (ProviderSpec, error) {
	return provider.Resolve(getenv, providerName, modelName, baseURL, openaiAPI)
}

// BuildModel is provider.Build.
func BuildModel(spec ProviderSpec) model.Model { return provider.Build(spec) }
