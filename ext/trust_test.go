package ext_test

import (
	"crypto/ed25519"
	"testing"

	"github.com/threads3/threads3/ext"
)

type capExt struct {
	ext.Extension
}

func (capExt) Capabilities() []ext.Capability { return []ext.Capability{ext.CapabilityTools} }

func TestTrustedRowsVerifySignatureAndCapabilities(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	use := "test/trust-cap"
	ext.Define(use, func(ext.Config) (ext.Extension, error) {
		return capExt{Extension: ext.Func("inner", func(*ext.Registry) error { return nil })}, nil
	})
	row, err := ext.SignRow(ext.Row{ID: "cap", Use: use, Capabilities: []ext.Capability{ext.CapabilityTools}}, priv, "test")
	if err != nil {
		t.Fatal(err)
	}
	if err := ext.VerifyRows([]ext.Row{row}, map[string]ed25519.PublicKey{"test": pub}); err != nil {
		t.Fatal(err)
	}
	if _, err := ext.BuildTrusted([]ext.Row{row}, map[string]ed25519.PublicKey{"test": pub}); err != nil {
		t.Fatal(err)
	}
	row.Capabilities = nil
	if err := ext.VerifyRows([]ext.Row{row}, map[string]ed25519.PublicKey{"test": pub}); err == nil {
		t.Fatal("tampered capabilities accepted")
	}
	unsigned := ext.Row{ID: "cap", Use: use}
	unsigned, err = ext.SignRow(unsigned, priv, "test")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ext.BuildTrusted([]ext.Row{unsigned}, map[string]ed25519.PublicKey{"test": pub}); err == nil {
		t.Fatal("missing capability grant accepted")
	}
}

func TestCheckCapabilitiesFailsClosed(t *testing.T) {
	row := ext.Row{ID: "x"}
	if err := ext.CheckCapabilities(row, capExt{}); err == nil {
		t.Fatal("ungranted capability accepted")
	}
	row.Capabilities = []ext.Capability{ext.CapabilityTools}
	if err := ext.CheckCapabilities(row, capExt{}); err != nil {
		t.Fatal(err)
	}
}
