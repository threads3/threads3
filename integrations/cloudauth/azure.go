package cloudauth

import (
	"context"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// AzureScope is the Entra ID scope of Azure OpenAI / AI Foundry.
const AzureScope = "https://cognitiveservices.azure.com/.default"

// AzureClientCredentials is an Entra ID app (service principal) signing
// in with a client secret: AZURE_TENANT_ID / AZURE_CLIENT_ID /
// AZURE_CLIENT_SECRET. authority defaults to
// https://login.microsoftonline.com.
func AzureClientCredentials(tenant, clientID, secret, authority string, client *http.Client) TokenSource {
	if authority == "" {
		authority = "https://login.microsoftonline.com"
	}
	endpoint := strings.TrimSuffix(authority, "/") + "/" + url.PathEscape(tenant) + "/oauth2/v2.0/token"
	return Cached(func(ctx context.Context) (string, time.Time, error) {
		return postForm(ctx, client, endpoint, url.Values{
			"grant_type": {"client_credentials"}, "client_id": {clientID},
			"client_secret": {secret}, "scope": {AzureScope}})
	})
}
