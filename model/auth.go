package model

import (
	"context"
	"net/http"
)

// Authorizer adds credentials to a provider HTTP request — cloud identities
// (Azure Entra ID, Google OAuth, AWS SigV4) where a fixed API key header
// does not fit. body is the request body already set on req (signers hash
// it). Adapters with an Authorizer send no API key header of their own.
type Authorizer interface {
	Authorize(ctx context.Context, req *http.Request, body []byte) error
}

// AuthorizerFunc adapts a function to Authorizer.
type AuthorizerFunc func(ctx context.Context, req *http.Request, body []byte) error

// Authorize calls f.
func (f AuthorizerFunc) Authorize(ctx context.Context, req *http.Request, body []byte) error {
	return f(ctx, req, body)
}
