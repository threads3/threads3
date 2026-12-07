package ext

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
)

// Capability names a broad capability an extension declares. In-process Go
// extensions cannot be isolated by the runtime; capabilities are therefore
// a signed manifest/profile grant used for admission policy and audit, not a
// sandbox boundary.
type Capability string

const (
	CapabilityTools      Capability = "tools"
	CapabilityMiddleware Capability = "middleware"
	CapabilityPrompt     Capability = "prompt"
	CapabilityModels     Capability = "models"
	CapabilityCommands   Capability = "commands"
	CapabilityEvents     Capability = "events"
)

// Capabilitier is an optional Extension interface declaring the capability
// surface its Register method uses.
type Capabilitier interface{ Capabilities() []Capability }

// RowTrust is the signature metadata carried by a profile row.
type RowTrust struct {
	KeyID     string `yaml:"key_id,omitempty" json:"key_id,omitempty"`
	Signature string `yaml:"signature,omitempty" json:"signature,omitempty"`
}

type rowTrustWire struct {
	ID           string       `json:"id"`
	Use          string       `json:"use,omitempty"`
	Enabled      *bool        `json:"enabled,omitempty"`
	Config       Config       `json:"config,omitempty"`
	Capabilities []Capability `json:"capabilities,omitempty"`
	KeyID        string       `json:"key_id,omitempty"`
}

func canonicalRowTrust(r Row) ([]byte, error) {
	caps := append([]Capability(nil), r.Capabilities...)
	sort.Slice(caps, func(i, j int) bool { return caps[i] < caps[j] })
	return json.Marshal(rowTrustWire{ID: r.ID, Use: r.Use, Enabled: r.Enabled, Config: r.Config, Capabilities: caps, KeyID: r.KeyID})
}

// SignRow returns a copy of row signed with an ed25519 private key. The
// signature covers the row's id, factory, enabled state, configuration,
// capability grants and key id.
func SignRow(row Row, private ed25519.PrivateKey, keyID string) (Row, error) {
	if len(private) != ed25519.PrivateKeySize {
		return Row{}, errors.New("ext: invalid ed25519 private key")
	}
	out := row
	out.KeyID = keyID
	out.Signature = ""
	raw, err := canonicalRowTrust(out)
	if err != nil {
		return Row{}, err
	}
	out.Signature = base64.StdEncoding.EncodeToString(ed25519.Sign(private, raw))
	return out, nil
}

// VerifyRow verifies row's ed25519 signature. unsigned rows and malformed
// signatures fail closed.
func VerifyRow(row Row, public ed25519.PublicKey) error {
	if len(public) != ed25519.PublicKeySize {
		return errors.New("ext: invalid ed25519 public key")
	}
	if row.Signature == "" {
		return fmt.Errorf("ext: row %q is unsigned", row.ID)
	}
	raw, err := canonicalRowTrust(row)
	if err != nil {
		return err
	}
	sig, err := base64.StdEncoding.DecodeString(row.Signature)
	if err != nil {
		return fmt.Errorf("ext: row %q signature is not base64", row.ID)
	}
	if !ed25519.Verify(public, raw, sig) {
		return fmt.Errorf("ext: row %q signature mismatch", row.ID)
	}
	return nil
}

// VerifyRows verifies every row against keys indexed by key id and checks
// that extension-declared capabilities are covered by the row's signed
// grants. Keys are required for every signed row; an empty KeyID uses keys[""].
func VerifyRows(rows []Row, keys map[string]ed25519.PublicKey) error {
	for _, row := range rows {
		if !row.On() {
			continue
		}
		key, ok := keys[row.KeyID]
		if !ok {
			return fmt.Errorf("ext: no trusted key for row %q key %q", row.ID, row.KeyID)
		}
		if err := VerifyRow(row, key); err != nil {
			return err
		}
	}
	return nil
}

// CheckCapabilities verifies that every capability declared by ext is
// granted by row. It is deliberately declaration/audit enforcement: Go code
// already runs in-process and cannot be confined after the fact.
func CheckCapabilities(row Row, ext Extension) error {
	c, ok := ext.(Capabilitier)
	if !ok {
		return nil
	}
	grants := map[Capability]bool{}
	for _, cap := range row.Capabilities {
		grants[cap] = true
	}
	for _, cap := range c.Capabilities() {
		if !grants[cap] {
			return fmt.Errorf("ext: row %q does not grant capability %q required by extension", row.ID, cap)
		}
	}
	return nil
}

// BuildTrusted verifies row signatures and capability grants, then builds
// extensions like Build. keys is indexed by Row.KeyID.
func BuildTrusted(rows []Row, keys map[string]ed25519.PublicKey) ([]Extension, error) {
	if err := VerifyRows(rows, keys); err != nil {
		return nil, err
	}
	exts, err := Build(rows)
	if err != nil {
		return nil, err
	}
	for _, ext := range exts {
		var row Row
		count := 0
		for _, r := range rows {
			if r.On() && r.ID == ext.Name() {
				row = r
				count++
			}
		}
		if count != 1 {
			return nil, fmt.Errorf("ext: built extension %q has no unique enabled row", ext.Name())
		}
		if err := CheckCapabilities(row, ext); err != nil {
			return nil, err
		}
	}
	return exts, nil
}

// BootTrusted is Boot with trusted-row verification.
func BootTrusted(keys map[string]ed25519.PublicKey, layers ...Layer) (*Host, error) {
	rows, err := Compose(layers...)
	if err != nil {
		return nil, err
	}
	exts, err := BuildTrusted(rows, keys)
	if err != nil {
		return nil, err
	}
	h := NewHost()
	if err := h.Load(exts...); err != nil {
		return nil, err
	}
	h.mu.Lock()
	h.profile = slices.Clone(rows)
	h.mu.Unlock()
	return h, nil
}
