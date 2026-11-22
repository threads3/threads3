package provider_test

import (
	"net/http"
	"time"

	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/provider"
)

// Per-tenant credentials and a custom HTTP client, without touching the
// process environment.
func ExampleOpenWith() {
	tenantKey := "sk-…" // from your secrets manager
	m, err := provider.OpenWith("anthropic:claude-sonnet-4-5", provider.Options{
		APIKey:     tenantKey,
		HTTPClient: &http.Client{Timeout: 10 * time.Minute},
	})
	if err != nil {
		panic(err)
	}
	a, err := deep.New(m)
	if err != nil {
		panic(err)
	}
	defer a.Close()
}
