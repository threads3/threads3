package serveapp

import (
	"context"
	"fmt"
	"github.com/threads3/framework/i18n"

	"github.com/threads3/framework/model"
	"github.com/threads3/framework/presets"
	"github.com/threads3/framework/schema"
)

// resolveDefault builds the server's default model from the resolved
// provider. When the provider could not be resolved (resolveErr, e.g. a
// missing API key) it fails, unless optional: then the default is a
// stand-in that refuses every call, so a host whose agents use other
// models (providers registered at run time) still starts.
func resolveDefault(spec presets.ProviderSpec, resolveErr error, optional bool) (model.Model, ModelInfo, string, error) {
	if resolveErr == nil {
		return presets.BuildModel(spec), ModelInfo{Name: "default", Label: spec.Describe(), Provider: spec.ProviderName, Model: spec.Model, Default: true}, spec.Describe(), nil
	}
	if !optional {
		return nil, ModelInfo{}, "", resolveErr
	}
	m := unconfiguredModel{provider: spec.ProviderName, reason: resolveErr.Error()}
	return m, ModelInfo{Name: "default", Label: i18n.T("Default model (not configured)"), Provider: spec.ProviderName, Model: unconfiguredName, Default: true}, "default model not configured", nil
}

const unconfiguredName = "unconfigured"

// unconfiguredModel stands in for a default model whose provider could
// not be resolved. Every call fails with capability_missing — so an
// agent's fallback models are tried next — naming the reason.
type unconfiguredModel struct{ provider, reason string }

func (m unconfiguredModel) Info() model.Info {
	return model.Info{Provider: m.provider, Model: unconfiguredName}
}

func (unconfiguredModel) Capabilities() model.Capabilities { return model.Capabilities{Tools: true} }

func (m unconfiguredModel) Stream(context.Context, *model.Request) (model.Stream, error) {
	return nil, schema.Errorf(schema.CodeCapabilityMissing,
		"the default model is not configured (%s): set its API key and restart the server, or choose a model from a configured provider", m.reason)
}

// unconfiguredWarning is the startup line for a stand-in default.
func unconfiguredWarning(reason error) string {
	return fmt.Sprintf("warning: default model not configured (%v): agents on the default model will fail until it is; models of configured providers work", reason)
}
