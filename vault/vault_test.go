package vault_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/vault"
)

func TestSubstitutePreservesJSONNumbersAndRedacts(t *testing.T) {
	t.Setenv("TEST_SECRET_TOKEN", `a"b`)
	in := json.RawMessage(`{"id":9007199254740993,"text":"token {{secret:token}}"}`)
	out, refs, err := vault.Substitute(context.Background(), vault.EnvVault("TEST_SECRET_"), in)
	if err != nil {
		t.Fatal(err)
	}
	if string(out) != `{"id":9007199254740993,"text":"token a\"b"}` {
		t.Fatalf("out %s", out)
	}
	blocks := vault.RedactBlocks([]schema.Block{{Type: schema.BlockText, Text: `json "a\"b" raw a"b`}}, refs)
	got := blocks[0].Text
	if got != `json "[secret:token]" raw [secret:token]` {
		t.Fatalf("redacted %q", got)
	}
}

func TestRedactJSONKeepsJSONValid(t *testing.T) {
	out := vault.RedactJSON(json.RawMessage(`{"n":123,"s":"123","nested":{"x":"prefix 123"}}`), []vault.Reference{{Name: "n", Value: "123"}})
	if !json.Valid(out) {
		t.Fatalf("invalid json %s", out)
	}
	if string(out) != `{"n":123,"nested":{"x":"prefix [secret:n]"},"s":"[secret:n]"}` {
		t.Fatalf("out %s", out)
	}
}

func TestSubstituteRejectsTrailingJSONAndMissingSecret(t *testing.T) {
	t.Setenv("TEST_SECRET_TOKEN", "x")
	if _, _, err := vault.Substitute(context.Background(), vault.EnvVault("TEST_SECRET_"), json.RawMessage(`{"x":"{{secret:token}}"} trailing`)); err == nil {
		t.Fatal("trailing JSON accepted")
	}
	if _, _, err := vault.Substitute(context.Background(), vault.EnvVault("TEST_SECRET_"), json.RawMessage(`{"x":"{{secret:missing}}"}`)); err == nil {
		t.Fatal("missing secret accepted")
	}
}

func TestFileVaultReadsHierarchicalSecretAndRejectsBadNames(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "github"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "github", "token"), []byte(" secret \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	sec, err := vault.FileVault(dir).Resolve(context.Background(), "vault://github/token")
	if err != nil || sec.Value != "secret" {
		t.Fatalf("%q %v", sec.Value, err)
	}
	if _, err := vault.FileVault(dir).Resolve(context.Background(), "vault://../token"); err == nil {
		t.Fatal("path escape accepted")
	}
}

func TestRedactStringPrefersLongestOverlappingSecret(t *testing.T) {
	refs := []vault.Reference{{Name: "short", Value: "abc"}, {Name: "long", Value: "abcdef"}}
	if got := vault.RedactString("abcdef", refs); got != "[secret:long]" {
		t.Fatalf("got %q", got)
	}
}

func TestJSONRewritesPreserveEmptyArrays(t *testing.T) {
	v := vault.VaultFunc(func(context.Context, string) (vault.Secret, error) {
		return vault.Secret{Value: "secret"}, nil
	})
	substituted, _, err := vault.Substitute(context.Background(), v, json.RawMessage(`{"items":[],"token":"{{secret:token}}"}`))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(substituted), `"items":[]`) {
		t.Fatalf("empty array corrupted: %s", substituted)
	}
	redacted := vault.RedactJSON(json.RawMessage(`{"items":[],"token":"secret"}`), []vault.Reference{{Name: "token", Value: "secret"}})
	if !strings.Contains(string(redacted), `"items":[]`) {
		t.Fatalf("empty array corrupted: %s", redacted)
	}
}

func TestRedactStringDoesNotRewriteMarkers(t *testing.T) {
	secrets := []vault.Reference{{Name: "long", Value: "topsecret"}, {Name: "short", Value: "secret"}}
	got := vault.RedactString("use topsecret and secret", secrets)
	if got != "use [secret:long] and [secret:short]" {
		t.Fatalf("redacted %q", got)
	}
}

func TestSubstituteRejectsCollidingObjectKeys(t *testing.T) {
	v := vault.VaultFunc(func(context.Context, string) (vault.Secret, error) { return vault.Secret{Value: "x"}, nil })
	_, _, err := vault.Substitute(context.Background(), v, json.RawMessage(`{"{{secret:github}}":1,"x":2}`))
	if err == nil || !strings.Contains(err.Error(), "duplicate object keys") {
		t.Fatalf("err=%v", err)
	}
}

func TestRedactErrorPreservesCancellationIdentity(t *testing.T) {
	err := vault.RedactError(fmt.Errorf("operation failed with secret: %w", context.Canceled), nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatal("cancellation identity lost")
	}
	if errors.Unwrap(err) != nil {
		t.Fatal("redacted error exposes its plaintext cause")
	}
}
