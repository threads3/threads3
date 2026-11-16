package cloudauth

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"time"
)

// GoogleScope is the OAuth scope Vertex AI needs.
const GoogleScope = "https://www.googleapis.com/auth/cloud-platform"

// GoogleConfig configures Google.
type GoogleConfig struct {
	// Getenv reads the environment (default os.Getenv).
	Getenv func(string) string
	// HTTPClient makes token requests (default http.DefaultClient).
	HTTPClient *http.Client
	// MetadataURL is the GCE metadata server (default
	// http://metadata.google.internal); "-" disables it.
	MetadataURL string
}

// Google is Application Default Credentials: GOOGLE_OAUTH_ACCESS_TOKEN (a
// token as is), else the JSON key named by GOOGLE_APPLICATION_CREDENTIALS
// or gcloud's application_default_credentials.json (service_account →
// signed JWT grant; authorized_user → refresh token), else the metadata
// server on Google Cloud. It returns the token source and the project the
// credentials name ("" when unknown).
func Google(cfg GoogleConfig) (TokenSource, string, error) {
	getenv := cfg.Getenv
	if getenv == nil {
		getenv = os.Getenv
	}
	if tok := getenv("GOOGLE_OAUTH_ACCESS_TOKEN"); tok != "" {
		return Static(tok), "", nil
	}
	path := getenv("GOOGLE_APPLICATION_CREDENTIALS")
	if path == "" {
		path = gcloudADC(getenv)
	}
	if path != "" {
		if data, err := os.ReadFile(path); err == nil {
			return googleFromJSON(data, cfg.HTTPClient)
		} else if getenv("GOOGLE_APPLICATION_CREDENTIALS") != "" {
			return nil, "", fmt.Errorf("GOOGLE_APPLICATION_CREDENTIALS: %w", err)
		}
	}
	if cfg.MetadataURL == "-" {
		return nil, "", fmt.Errorf("google: %w (set GOOGLE_APPLICATION_CREDENTIALS or run gcloud auth application-default login)", ErrNoCredentials)
	}
	base := cfg.MetadataURL
	if base == "" {
		base = "http://metadata.google.internal"
	}
	return Cached(func(ctx context.Context) (string, time.Time, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/computeMetadata/v1/instance/service-accounts/default/token", nil)
		if err != nil {
			return "", time.Time{}, err
		}
		req.Header.Set("Metadata-Flavor", "Google")
		return doToken(cfg.HTTPClient, req)
	}), "", nil
}

// gcloudADC is the path gcloud writes application default credentials to.
func gcloudADC(getenv func(string) string) string {
	if dir := getenv("CLOUDSDK_CONFIG"); dir != "" {
		return filepath.Join(dir, "application_default_credentials.json")
	}
	if runtime.GOOS == "windows" {
		if app := getenv("APPDATA"); app != "" {
			return filepath.Join(app, "gcloud", "application_default_credentials.json")
		}
		return ""
	}
	if home := getenv("HOME"); home != "" {
		return filepath.Join(home, ".config", "gcloud", "application_default_credentials.json")
	}
	return ""
}

type googleKey struct {
	Type         string `json:"type"`
	ProjectID    string `json:"project_id"`
	QuotaProject string `json:"quota_project_id"`
	ClientEmail  string `json:"client_email"`
	PrivateKey   string `json:"private_key"`
	PrivateKeyID string `json:"private_key_id"`
	TokenURI     string `json:"token_uri"`
	ClientID     string `json:"client_id"`
	ClientSecret string `json:"client_secret"`
	RefreshToken string `json:"refresh_token"`
}

// GoogleJSON is a token source from the contents of a Google credentials
// file (service_account or authorized_user) — hosts that keep the key
// themselves instead of in GOOGLE_APPLICATION_CREDENTIALS. It returns the
// project the credentials name; client nil = http.DefaultClient.
func GoogleJSON(data []byte, client *http.Client) (TokenSource, string, error) {
	if client == nil {
		client = http.DefaultClient
	}
	return googleFromJSON(data, client)
}

func googleFromJSON(data []byte, client *http.Client) (TokenSource, string, error) {
	var k googleKey
	if err := json.Unmarshal(data, &k); err != nil {
		return nil, "", fmt.Errorf("google credentials: %w", err)
	}
	tokenURI := k.TokenURI
	if tokenURI == "" {
		tokenURI = "https://oauth2.googleapis.com/token"
	}
	switch k.Type {
	case "service_account":
		key, err := parseRSAKey(k.PrivateKey)
		if err != nil {
			return nil, "", err
		}
		return Cached(func(ctx context.Context) (string, time.Time, error) {
			assertion, err := signJWT(key, k.PrivateKeyID, map[string]any{
				"iss": k.ClientEmail, "scope": GoogleScope, "aud": tokenURI,
				"iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix(),
			})
			if err != nil {
				return "", time.Time{}, err
			}
			return postForm(ctx, client, tokenURI, url.Values{
				"grant_type": {"urn:ietf:params:oauth:grant-type:jwt-bearer"}, "assertion": {assertion}})
		}), k.ProjectID, nil
	case "authorized_user":
		if k.RefreshToken == "" {
			return nil, "", errors.New("google credentials: authorized_user without refresh_token")
		}
		return Cached(func(ctx context.Context) (string, time.Time, error) {
			return postForm(ctx, client, tokenURI, url.Values{
				"grant_type": {"refresh_token"}, "refresh_token": {k.RefreshToken},
				"client_id": {k.ClientID}, "client_secret": {k.ClientSecret}})
		}), k.QuotaProject, nil
	}
	return nil, "", fmt.Errorf("google credentials: unsupported type %q", k.Type)
}

func parseRSAKey(pemText string) (*rsa.PrivateKey, error) {
	block, _ := pem.Decode([]byte(pemText))
	if block == nil {
		return nil, errors.New("google credentials: private_key is not PEM")
	}
	if k, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		if rk, ok := k.(*rsa.PrivateKey); ok {
			return rk, nil
		}
		return nil, errors.New("google credentials: private_key is not RSA")
	}
	k, err := x509.ParsePKCS1PrivateKey(block.Bytes)
	if err != nil {
		return nil, errors.New("google credentials: cannot parse private_key")
	}
	return k, nil
}

// signJWT returns an RS256 JWT of claims.
func signJWT(key *rsa.PrivateKey, kid string, claims map[string]any) (string, error) {
	header := map[string]string{"alg": "RS256", "typ": "JWT"}
	if kid != "" {
		header["kid"] = kid
	}
	h, _ := json.Marshal(header)
	c, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	enc := base64.RawURLEncoding
	signing := enc.EncodeToString(h) + "." + enc.EncodeToString(c)
	sum := sha256.Sum256([]byte(signing))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, sum[:])
	if err != nil {
		return "", err
	}
	return signing + "." + enc.EncodeToString(sig), nil
}
