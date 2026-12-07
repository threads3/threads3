// Package assets versions the named inputs of agent systems (prompts,
// skills, definitions, profiles, datasets and tool descriptions) and
// resolves labels such as prod and canary to exact content digests.
package assets

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// Kind classifies an asset. Applications may use additional kinds with
// the same validation rules, but these are the framework's core kinds.
type Kind string

const (
	KindPrompt   Kind = "prompt"
	KindSkill    Kind = "skill"
	KindAgent    Kind = "agent"
	KindProfile  Kind = "profile"
	KindDataset  Kind = "dataset"
	KindToolDesc Kind = "tool_desc"
)

// Ref identifies an asset version. Version is backend-assigned opaque
// versioning ("latest" or empty selects the newest one); Digest is the
// lowercase sha256 hex digest of Asset.Data and pins those content bytes.
type Ref struct {
	Kind    string `json:"kind"`
	Name    string `json:"name"`
	Version string `json:"version,omitempty"`
	Digest  string `json:"digest,omitempty"`
}

// Asset is the stored content. Version, Digest and CreatedAt are assigned
// by stores; Put reads only Kind, Name, MediaType, Data and Metadata.
type Asset struct {
	Kind      string            `json:"kind"`
	Name      string            `json:"name"`
	Version   string            `json:"version,omitempty"`
	Digest    string            `json:"digest,omitempty"`
	MediaType string            `json:"media_type,omitempty"`
	Data      []byte            `json:"data,omitempty"`
	Metadata  map[string]string `json:"metadata,omitempty"`
	CreatedAt time.Time         `json:"created_at,omitempty"`
}

// Ref returns the exact identity of a stored asset.
func (a Asset) Ref() Ref {
	return Ref{Kind: a.Kind, Name: a.Name, Version: a.Version, Digest: a.Digest}
}

// Version is one item of an asset history, newest first.
type Version struct {
	Ref       Ref       `json:"ref"`
	Message   string    `json:"message,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

var (
	ErrInvalid   = errors.New("assets: invalid")
	ErrNotFound  = errors.New("assets: not found")
	ErrNoLabeler = errors.New("assets: store does not resolve labels")
)

// Store is the versioned asset contract. Versions are immutable. Get and
// History return copies; Put assigns Version, Digest and CreatedAt and stores
// a copy of the input. Re-putting bytes/metadata identical to the latest
// version returns that version instead of creating a duplicate. Label requires
// a concrete version; when Ref.Digest is present it must match that version.
type Store interface {
	Get(ctx context.Context, ref Ref) (Asset, error)
	Put(ctx context.Context, a Asset, msg string) (Ref, error)
	History(ctx context.Context, kind, name string) ([]Version, error)
	Label(ctx context.Context, ref Ref, label string) error
}

// LabelStore resolves mutable deployment labels to exact refs. Every
// backend in this package implements it.
type LabelStore interface {
	Store
	ResolveLabel(ctx context.Context, kind, name, label string) (Ref, error)
}

// Digest returns the canonical digest format for content bytes.
func Digest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// ValidateRef checks the asset identity fields. Version may be empty or
// "latest"; a digest must be lowercase sha256 hex when present.
func ValidateRef(r Ref) error {
	if err := ValidateKind(r.Kind); err != nil {
		return err
	}
	if err := ValidateName(r.Name); err != nil {
		return err
	}
	if err := validateToken("version", r.Version, true); err != nil {
		return err
	}
	if r.Digest != "" {
		if len(r.Digest) != 64 {
			return fmt.Errorf("%w digest %q", ErrInvalid, r.Digest)
		}
		for _, c := range r.Digest {
			if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
				return fmt.Errorf("%w digest %q", ErrInvalid, r.Digest)
			}
		}
	}
	return nil
}

// ValidateKind checks an asset kind.
func ValidateKind(kind string) error {
	if err := validateToken("kind", kind, false); err != nil {
		return err
	}
	if strings.ContainsAny(kind, `/\\`) || kind == "." || kind == ".." {
		return fmt.Errorf("%w kind %q", ErrInvalid, kind)
	}
	return validatePathPart("kind", kind)
}

// ValidateName checks an asset path name. Hierarchical names use forward
// slashes; empty, absolute, dot, dot-dot and backslash paths are invalid.
// The segments "content" and "asset.json" are reserved case-insensitively
// by the git worktree encoding.
func ValidateName(name string) error {
	if !utf8.ValidString(name) {
		return fmt.Errorf("%w name invalid utf-8", ErrInvalid)
	}
	if len(name) > 200 {
		return fmt.Errorf("%w name too long", ErrInvalid)
	}
	if name == "" || strings.HasPrefix(name, "/") || strings.Contains(name, "\\") || path.Clean(name) != name {
		return fmt.Errorf("%w name %q", ErrInvalid, name)
	}
	for _, part := range strings.Split(name, "/") {
		if part == "" || part == "." || part == ".." || strings.EqualFold(part, "content") || strings.EqualFold(part, "asset.json") {
			return fmt.Errorf("%w name %q", ErrInvalid, name)
		}
		if err := validatePathPart("name", part); err != nil {
			return err
		}
	}
	return nil
}

// ValidateLabel checks a mutable routing label.
func ValidateLabel(label string) error {
	return validateToken("label", label, false)
}

func validateToken(what, s string, empty bool) error {
	if !utf8.ValidString(s) {
		return fmt.Errorf("%w %s invalid utf-8", ErrInvalid, what)
	}
	if s == "" {
		if empty {
			return nil
		}
		return fmt.Errorf("%w empty %s", ErrInvalid, what)
	}
	if len(s) > 200 {
		return fmt.Errorf("%w %s too long", ErrInvalid, what)
	}
	for _, r := range s {
		if unicode.IsControl(r) || unicode.IsSpace(r) {
			return fmt.Errorf("%w %s %q", ErrInvalid, what, s)
		}
	}
	return nil
}

func validateText(what, s string) error {
	if !utf8.ValidString(s) {
		return fmt.Errorf("%w %s invalid utf-8", ErrInvalid, what)
	}
	if len(s) > 200 {
		return fmt.Errorf("%w %s too long", ErrInvalid, what)
	}
	for _, r := range s {
		if unicode.IsControl(r) {
			return fmt.Errorf("%w %s %q", ErrInvalid, what, s)
		}
	}
	return nil
}

func validateMetadataText(what, s string, empty bool) error {
	if !utf8.ValidString(s) {
		return fmt.Errorf("%w %s invalid utf-8", ErrInvalid, what)
	}
	if s == "" && !empty {
		return fmt.Errorf("%w empty %s", ErrInvalid, what)
	}
	if strings.ContainsRune(s, '\x00') {
		return fmt.Errorf("%w %s contains NUL", ErrInvalid, what)
	}
	return nil
}

func validatePathPart(what, s string) error {
	if strings.TrimSpace(s) != s || strings.HasSuffix(s, ".") {
		return fmt.Errorf("%w %s %q", ErrInvalid, what, s)
	}
	upper := strings.ToUpper(s)
	base, _, _ := strings.Cut(upper, ".")
	switch base {
	case "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9":
		return fmt.Errorf("%w %s %q", ErrInvalid, what, s)
	}
	for _, r := range s {
		if unicode.IsControl(r) || strings.ContainsRune(`<>:|?*"`, r) {
			return fmt.Errorf("%w %s %q", ErrInvalid, what, s)
		}
	}
	return nil
}

func validateAsset(a Asset) error {
	if err := ValidateKind(a.Kind); err != nil {
		return err
	}
	if err := ValidateName(a.Name); err != nil {
		return err
	}
	for k, v := range a.Metadata {
		if err := validateMetadataText("metadata key", k, false); err != nil {
			return err
		}
		if err := validateMetadataText("metadata value", v, true); err != nil {
			return err
		}
	}
	return validateText("media type", a.MediaType)
}

func validateMessage(msg string) error {
	if !utf8.ValidString(msg) {
		return fmt.Errorf("%w message invalid utf-8", ErrInvalid)
	}
	if len(msg) > 4096 {
		return fmt.Errorf("%w message over 4 KiB", ErrInvalid)
	}
	if strings.ContainsRune(msg, '\x00') {
		return fmt.Errorf("%w message contains NUL", ErrInvalid)
	}
	return nil
}

func copyAsset(a Asset) Asset {
	a.Data = append([]byte(nil), a.Data...)
	if a.Metadata != nil {
		md := make(map[string]string, len(a.Metadata))
		for k, v := range a.Metadata {
			md[k] = v
		}
		a.Metadata = md
	}
	return a
}

func exactVersion(r Ref) bool {
	return r.Version != "" && r.Version != "latest"
}

func digestMismatch(ref Ref, got string) error {
	if ref.Digest != "" && ref.Digest != got {
		return fmt.Errorf("%w: digest mismatch for %s/%s@%s", ErrNotFound, ref.Kind, ref.Name, ref.Version)
	}
	return nil
}
