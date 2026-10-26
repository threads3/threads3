package trustpin

import (
	"os"
	"path/filepath"
	"testing"
)

func TestPinCheck(t *testing.T) {
	cfg := t.TempDir()
	target := filepath.Join(t.TempDir(), "f.json")
	os.WriteFile(target, []byte(`{"a":1}`), 0o600)
	// untrusted before pinning
	if ok, _ := Check(cfg, "trusted-x.json", "key", target); ok {
		t.Fatal("untrusted target passed Check")
	}
	digest, err := Pin(cfg, "trusted-x.json", "key", target)
	if err != nil || digest == "" {
		t.Fatalf("pin: %v", err)
	}
	if ok, _ := Check(cfg, "trusted-x.json", "key", target); !ok {
		t.Fatal("pinned target failed Check")
	}
	// changed content → untrusted
	os.WriteFile(target, []byte(`{"a":2}`), 0o600)
	if ok, _ := Check(cfg, "trusted-x.json", "key", target); ok {
		t.Fatal("changed content still trusted")
	}
	// perms: 0600
	st, _ := os.Stat(filepath.Join(cfg, "trusted-x.json"))
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("store file perms: %v", st.Mode())
	}
}
