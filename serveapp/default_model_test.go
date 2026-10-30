package serveapp

import (
	"context"
	"strings"
	"testing"

	"github.com/threads3/framework/presets"
	"github.com/threads3/framework/schema"
)

func TestResolveDefaultWithoutKey(t *testing.T) {
	env := func(string) string { return "" }
	spec, rerr := presets.ResolveProvider(env, "openrouter", "", "", "")
	if rerr == nil {
		t.Fatal("expected a missing-key error")
	}
	// required (app, desktop, threads3 serve): startup fails as before
	if _, _, _, err := resolveDefault(spec, rerr, false); err == nil {
		t.Fatal("a missing key must fail startup unless the default is optional")
	}
	// optional (platform): a stand-in that refuses calls and says why
	m, info, label, err := resolveDefault(spec, rerr, true)
	if err != nil || m == nil || !info.Default || info.Name != "default" || label == "" {
		t.Fatalf("m=%v info=%+v label=%q err=%v", m, info, label, err)
	}
	_, err = m.Stream(context.Background(), nil)
	if schema.CodeOf(err) != schema.CodeCapabilityMissing || !strings.Contains(err.Error(), "OPENROUTER_API_KEY") {
		t.Fatalf("stand-in error: %v", err)
	}
	// a resolved provider builds the real model either way
	ok := func(k string) string { return map[string]string{"OPENROUTER_API_KEY": "k"}[k] }
	spec, rerr = presets.ResolveProvider(ok, "openrouter", "", "", "")
	if m, info, _, err := resolveDefault(spec, rerr, true); err != nil || info.Model == unconfiguredName || m.Info().Model == unconfiguredName {
		t.Fatalf("resolved: %+v %v", info, err)
	}
}
