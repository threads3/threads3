package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestValidateListenAddr(t *testing.T) {
	for _, addr := range []string{
		"127.0.0.1:7433", "localhost:7433", ":7433", "[::1]:7433",
	} {
		if err := validateListenAddr(addr, false); err != nil {
			t.Errorf("loopback %q rejected: %v", addr, err)
		}
	}
	for _, addr := range []string{
		"0.0.0.0:7433", "192.168.1.5:7433", "example.com:7433",
	} {
		if err := validateListenAddr(addr, false); err == nil {
			t.Errorf("non-loopback %q accepted without --allow-remote", addr)
		}
		if err := validateListenAddr(addr, true); err != nil {
			t.Errorf("%q rejected with --allow-remote: %v", addr, err)
		}
	}
}

func TestLoadOrCreateToken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sub", "server.token")
	tok, err := loadOrCreateToken(path)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if len(tok) != 64 {
		t.Fatalf("token len = %d, want 64 hex chars", len(tok))
	}
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %o, want 600", fi.Mode().Perm())
	}
	// Second call reads the same token.
	tok2, err := loadOrCreateToken(path)
	if err != nil || tok2 != tok {
		t.Fatalf("reload: %v %q", err, tok2)
	}
	// Empty file is an error.
	empty := filepath.Join(t.TempDir(), "empty.token")
	os.WriteFile(empty, []byte("\n"), 0o600)
	if _, err := loadOrCreateToken(empty); err == nil ||
		!strings.Contains(err.Error(), "empty") {
		t.Fatalf("empty token err = %v", err)
	}
}
