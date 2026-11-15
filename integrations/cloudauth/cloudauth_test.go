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
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

var ctx = context.Background()

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestGoogleServiceAccount(t *testing.T) {
	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	der, _ := x509.MarshalPKCS8PrivateKey(key)
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		r.ParseForm()
		parts := strings.Split(r.Form.Get("assertion"), ".")
		if r.Form.Get("grant_type") != "urn:ietf:params:oauth:grant-type:jwt-bearer" || len(parts) != 3 {
			http.Error(w, `{"error":"invalid_grant"}`, 400)
			return
		}
		sig, _ := base64.RawURLEncoding.DecodeString(parts[2])
		sum := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
		if rsa.VerifyPKCS1v15(&key.PublicKey, crypto.SHA256, sum[:], sig) != nil {
			http.Error(w, `{"error":"bad signature"}`, 400)
			return
		}
		claims, _ := base64.RawURLEncoding.DecodeString(parts[1])
		var c map[string]any
		json.Unmarshal(claims, &c)
		if c["iss"] != "sa@p.iam.gserviceaccount.com" || c["scope"] != GoogleScope {
			http.Error(w, `{"error":"claims"}`, 400)
			return
		}
		w.Write([]byte(`{"access_token":"ya29.sa","expires_in":3600}`))
	}))
	defer srv.Close()
	keyJSON, _ := json.Marshal(map[string]string{"type": "service_account", "project_id": "proj-1",
		"client_email": "sa@p.iam.gserviceaccount.com", "private_key_id": "k1", "token_uri": srv.URL,
		"private_key": string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))})
	path := filepath.Join(t.TempDir(), "key.json")
	os.WriteFile(path, keyJSON, 0o600)
	ts, project, err := Google(GoogleConfig{Getenv: env(map[string]string{"GOOGLE_APPLICATION_CREDENTIALS": path}), MetadataURL: "-"})
	if err != nil || project != "proj-1" {
		t.Fatal(err, project)
	}
	for range 3 {
		if tok, err := ts.Token(ctx); err != nil || tok != "ya29.sa" {
			t.Fatal(tok, err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("token not cached: %d fetches", calls.Load())
	}
}

func TestGoogleAuthorizedUserAndMetadata(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/computeMetadata/v1/instance/service-accounts/default/token" && r.Header.Get("Metadata-Flavor") == "Google":
			w.Write([]byte(`{"access_token":"meta","expires_in":100}`))
		case r.ParseForm() == nil && r.Form.Get("grant_type") == "refresh_token" && r.Form.Get("refresh_token") == "rt":
			w.Write([]byte(`{"access_token":"user","expires_in":3600}`))
		default:
			w.WriteHeader(401)
			w.Write([]byte(`{"error":"unauthorized_client","error_description":"nope"}`))
		}
	}))
	defer srv.Close()
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "application_default_credentials.json"), []byte(`{"type":"authorized_user","client_id":"c","client_secret":"s","refresh_token":"rt","quota_project_id":"qp","token_uri":"`+srv.URL+`"}`), 0o600)
	ts, project, err := Google(GoogleConfig{Getenv: env(map[string]string{"CLOUDSDK_CONFIG": dir})})
	if err != nil || project != "qp" {
		t.Fatal(err, project)
	}
	if tok, err := ts.Token(ctx); tok != "user" || err != nil {
		t.Fatal(tok, err)
	}
	ts, _, _ = Google(GoogleConfig{Getenv: env(map[string]string{"HOME": t.TempDir()}), MetadataURL: srv.URL})
	if tok, err := ts.Token(ctx); tok != "meta" || err != nil {
		t.Fatal(tok, err)
	}
	if _, _, err := Google(GoogleConfig{Getenv: env(nil), MetadataURL: "-"}); err == nil {
		t.Fatal("no credentials")
	}
	if ts, _, _ := Google(GoogleConfig{Getenv: env(map[string]string{"GOOGLE_OAUTH_ACCESS_TOKEN": "static"})}); ts != Static("static") {
		t.Fatal("static token")
	}
	bad, _, _ := googleFromJSON([]byte(`{"type":"authorized_user","refresh_token":"wrong","client_secret":"s3cr3t","token_uri":"`+srv.URL+`"}`), nil)
	if _, err := bad.Token(ctx); err == nil || !strings.Contains(err.Error(), "unauthorized_client: nope") || strings.Contains(err.Error(), "s3cr3t") {
		t.Fatalf("error: %v", err)
	}
}

func TestAzureClientCredentialsAndHeaders(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.ParseForm()
		if r.URL.Path != "/tenant-1/oauth2/v2.0/token" || r.Form.Get("scope") != AzureScope || r.Form.Get("client_secret") != "sec" {
			w.WriteHeader(400)
			return
		}
		w.Write([]byte(`{"access_token":"entra","expires_in":3600}`))
	}))
	defer srv.Close()
	req := httptest.NewRequest("POST", "http://x/", nil)
	if err := Bearer(AzureClientCredentials("tenant-1", "app", "sec", srv.URL, nil)).Authorize(ctx, req, nil); err != nil || req.Header.Get("Authorization") != "Bearer entra" {
		t.Fatal(err, req.Header)
	}
	Header("api-key", "k").Authorize(ctx, req, nil)
	if req.Header.Get("api-key") != "k" {
		t.Fatal(req.Header)
	}
}
