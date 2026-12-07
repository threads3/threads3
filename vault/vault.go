// Package vault resolves secret references at tool execution boundaries and
// redacts plaintext values before durable results are memoized.
package vault

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/threads3/threads3/schema"
)

// Secret is one resolved credential. Value must never be written to logs,
// model requests or tool results; RedactBlocks removes it recursively.
type Secret struct {
	Value   string `json:"-"`
	Version string `json:"version,omitempty"`
}

// Vault resolves vault:// references at the execution boundary.
type Vault interface {
	Resolve(ctx context.Context, ref string) (Secret, error)
}

// VaultFunc adapts a function to Vault.
type VaultFunc func(ctx context.Context, ref string) (Secret, error)

// Resolve implements Vault.
func (f VaultFunc) Resolve(ctx context.Context, ref string) (Secret, error) { return f(ctx, ref) }

var validSecretName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_./-]{0,127}$`)

// Ref validates name and returns its canonical vault:// reference. Slashes
// address hierarchical secret stores; '..' and empty path elements are not
// valid names.
func Ref(name string) (string, error) {
	if !validSecretName.MatchString(name) || strings.Contains(name, "..") || strings.Contains(name, "//") || strings.HasSuffix(name, "/") {
		return "", fmt.Errorf("invalid secret reference %q", name)
	}
	return "vault://" + name, nil
}

// EnvVault resolves vault://name from environment variables. Name is
// upper-cased and '-'/'/'/'.' become '_'; prefix is prepended. For example
// EnvVault("THREADS3_SECRET_") resolves vault://github/token from
// THREADS3_SECRET_GITHUB_TOKEN.
func EnvVault(prefix string) Vault {
	return VaultFunc(func(_ context.Context, ref string) (Secret, error) {
		name, err := refName(ref)
		if err != nil {
			return Secret{}, err
		}
		key := prefix + strings.NewReplacer("-", "_", "/", "_", ".", "_").Replace(strings.ToUpper(name))
		v, ok := os.LookupEnv(key)
		if !ok || v == "" {
			return Secret{}, fmt.Errorf("secret %q is not configured", name)
		}
		return Secret{Value: v}, nil
	})
}

// FileVault resolves vault://name from the corresponding file below dir.
// Reference names reject '.' and '..' path elements, so joins cannot escape
// the vault directory.
func FileVault(dir string) Vault {
	return VaultFunc(func(_ context.Context, ref string) (Secret, error) {
		name, err := refName(ref)
		if err != nil {
			return Secret{}, err
		}
		root, err := os.OpenRoot(dir)
		if err != nil {
			return Secret{}, fmt.Errorf("secret %q is not configured", name)
		}
		defer root.Close()
		f, err := root.Open(filepath.FromSlash(name))
		if err != nil {
			return Secret{}, fmt.Errorf("secret %q is not configured", name)
		}
		data, err := io.ReadAll(f)
		_ = f.Close()
		if err != nil {
			return Secret{}, fmt.Errorf("secret %q is not configured", name)
		}
		v := strings.TrimSpace(string(data))
		if v == "" {
			return Secret{}, fmt.Errorf("secret %q is empty", name)
		}
		return Secret{Value: v}, nil
	})
}

func refName(ref string) (string, error) {
	if !strings.HasPrefix(ref, "vault://") {
		return "", fmt.Errorf("invalid secret reference %q", ref)
	}
	name := strings.TrimPrefix(ref, "vault://")
	if _, err := Ref(name); err != nil {
		return "", err
	}
	return name, nil
}

var secretTemplate = regexp.MustCompile(`\{\{secret:([A-Za-z0-9][A-Za-z0-9_./-]{0,127})\}\}`)

// Reference is one resolved secret used for exact-value redaction.
type Reference struct {
	Name  string
	Value string
}

// Substitute replaces {{secret:name}} templates in a JSON copy and returns resolved references.
func Substitute(ctx context.Context, v Vault, input json.RawMessage) (json.RawMessage, []Reference, error) {
	if len(secretTemplate.Find(input)) == 0 {
		return append(json.RawMessage(nil), input...), nil, nil
	}
	var decoded any
	dec := json.NewDecoder(bytes.NewReader(input))
	dec.UseNumber()
	if err := dec.Decode(&decoded); err != nil {
		return nil, nil, errors.New("tool input is not valid JSON")
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, nil, errors.New("tool input is not one JSON value")
	}
	secrets := map[string]Reference{}
	if v == nil {
		v = VaultFunc(func(context.Context, string) (Secret, error) { return Secret{}, errors.New("no vault configured") })
	}
	var walk func(any) (any, error)
	walk = func(x any) (any, error) {
		switch x := x.(type) {
		case string:
			matches := secretTemplate.FindAllStringSubmatchIndex(x, -1)
			if len(matches) == 0 {
				return x, nil
			}
			var b strings.Builder
			pos := 0
			for _, match := range matches {
				b.WriteString(x[pos:match[0]])
				name := x[match[2]:match[3]]
				key, err := Ref(name)
				if err != nil {
					return nil, err
				}
				rs, ok := secrets[key]
				if !ok {
					sec, err := v.Resolve(ctx, key)
					if err != nil {
						return nil, fmt.Errorf("secret %q unavailable", name)
					}
					if sec.Value == "" {
						return nil, fmt.Errorf("secret %q is empty", name)
					}
					rs = Reference{Name: name, Value: sec.Value}
					secrets[key] = rs
				}
				b.WriteString(rs.Value)
				pos = match[1]
			}
			b.WriteString(x[pos:])
			return b.String(), nil
		case []any:
			out := make([]any, len(x))
			copy(out, x)
			for i := range out {
				v, err := walk(out[i])
				if err != nil {
					return nil, err
				}
				out[i] = v
			}
			return out, nil
		case map[string]any:
			out := make(map[string]any, len(x))
			keys := make([]string, 0, len(x))
			for k := range x {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				nk, err := walk(k)
				if err != nil {
					return nil, err
				}
				ks, ok := nk.(string)
				if !ok {
					return nil, errors.New("secret template produced a non-string object key")
				}
				if _, dup := out[ks]; dup {
					return nil, errors.New("secret template produced duplicate object keys")
				}
				nv, err := walk(x[k])
				if err != nil {
					return nil, err
				}
				out[ks] = nv
			}
			return out, nil
		default:
			return x, nil
		}
	}
	decoded, err := walk(decoded)
	if err != nil {
		return nil, nil, err
	}
	out, err := json.Marshal(decoded)
	if err != nil {
		return nil, nil, err
	}
	list := make([]Reference, 0, len(secrets))
	for _, sec := range secrets {
		list = append(list, sec)
	}
	return out, sortedReferences(list), nil
}

// RedactJSON returns raw with exact secret values recursively redacted from
// JSON strings and object keys. The output remains valid JSON; malformed
// input falls back to byte-level exact replacement.
func RedactJSON(raw json.RawMessage, secrets []Reference) json.RawMessage {
	var decoded any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&decoded); err != nil {
		return json.RawMessage(RedactString(string(raw), secrets))
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return json.RawMessage(RedactString(string(raw), secrets))
	}
	var walk func(any) any
	walk = func(x any) any {
		switch x := x.(type) {
		case string:
			return RedactString(x, secrets)
		case []any:
			out := make([]any, len(x))
			copy(out, x)
			for i := range out {
				out[i] = walk(out[i])
			}
			return out
		case map[string]any:
			out := make(map[string]any, len(x))
			keys := make([]string, 0, len(x))
			for k := range x {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				out[RedactString(k, secrets)] = walk(x[k])
			}
			return out
		default:
			return x
		}
	}
	out, err := json.Marshal(walk(decoded))
	if err != nil {
		return json.RawMessage(RedactString(string(raw), secrets))
	}
	return out
}

// RedactBlocks returns blocks with exact secret values recursively replaced.
func RedactBlocks(blocks []schema.Block, secrets []Reference) []schema.Block {
	out := append([]schema.Block(nil), blocks...)
	for i := range out {
		out[i].Text = RedactString(out[i].Text, secrets)
		out[i].Thinking = RedactString(out[i].Thinking, secrets)
		out[i].Signature = RedactString(out[i].Signature, secrets)
		out[i].Redacted = RedactString(out[i].Redacted, secrets)
		out[i].MediaType = RedactString(out[i].MediaType, secrets)
		out[i].URL = RedactString(out[i].URL, secrets)
		out[i].Name = RedactString(out[i].Name, secrets)
		out[i].Ref = RedactString(out[i].Ref, secrets)
		out[i].ToolCallID = RedactString(out[i].ToolCallID, secrets)
		out[i].ToolName = RedactString(out[i].ToolName, secrets)
		if len(out[i].Data) != 0 {
			out[i].Data = []byte(RedactString(string(out[i].Data), secrets))
		}
		if len(out[i].Input) != 0 {
			out[i].Input = RedactJSON(out[i].Input, secrets)
		}
		if len(out[i].Content) != 0 {
			out[i].Content = RedactBlocks(out[i].Content, secrets)
		}
		if len(out[i].ProviderMeta) != 0 {
			cp := make(map[string]json.RawMessage, len(out[i].ProviderMeta))
			for k, v := range out[i].ProviderMeta {
				cp[RedactString(k, secrets)] = RedactJSON(v, secrets)
			}
			out[i].ProviderMeta = cp
		}
	}
	return out
}

func sortedReferences(secrets []Reference) []Reference {
	out := append([]Reference(nil), secrets...)
	sort.Slice(out, func(i, j int) bool {
		if len(out[i].Value) != len(out[j].Value) {
			return len(out[i].Value) > len(out[j].Value)
		}
		return out[i].Name < out[j].Name
	})
	return out
}

type redactionPattern struct {
	text   string
	marker string
}

func redactionPatterns(secrets []Reference) []redactionPattern {
	byText := map[string]string{}
	ordered := append([]Reference(nil), secrets...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Name < ordered[j].Name })
	for _, sec := range ordered {
		if sec.Value == "" {
			continue
		}
		marker := "[secret:" + sec.Name + "]"
		if _, ok := byText[sec.Value]; !ok {
			byText[sec.Value] = marker
		}
		if raw, err := json.Marshal(sec.Value); err == nil && len(raw) >= 2 {
			escaped := string(raw[1 : len(raw)-1])
			if escaped != sec.Value {
				if _, ok := byText[escaped]; !ok {
					byText[escaped] = marker
				}
			}
		}
	}
	patterns := make([]redactionPattern, 0, len(byText))
	for text, marker := range byText {
		patterns = append(patterns, redactionPattern{text: text, marker: marker})
	}
	sort.Slice(patterns, func(i, j int) bool {
		if len(patterns[i].text) != len(patterns[j].text) {
			return len(patterns[i].text) > len(patterns[j].text)
		}
		return patterns[i].text < patterns[j].text
	})
	return patterns
}

// RedactString replaces exact secret values in s. Matching is simultaneous,
// so replacement markers are never rewritten by another secret pattern.
func RedactString(s string, secrets []Reference) string {
	patterns := redactionPatterns(secrets)
	if len(patterns) == 0 || s == "" {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		matched := false
		for _, pattern := range patterns {
			if strings.HasPrefix(s[i:], pattern.text) {
				b.WriteString(pattern.marker)
				i += len(pattern.text)
				matched = true
				break
			}
		}
		if !matched {
			b.WriteByte(s[i])
			i++
		}
	}
	return b.String()
}

type redactedError struct {
	err error
	msg string
}

func (e *redactedError) Error() string { return e.msg }

func (e *redactedError) Is(target error) bool { return errors.Is(e.err, target) }

// RedactError replaces exact secret values in err while preserving errors.Is
// identity (notably context cancellation) without exposing the original
// plaintext error through Unwrap.
func RedactError(err error, secrets []Reference) error {
	if err == nil {
		return nil
	}
	return &redactedError{err: err, msg: RedactString(err.Error(), secrets)}
}
