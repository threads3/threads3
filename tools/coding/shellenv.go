package coding

import (
	"os"
	"sort"
	"strings"
)

// sensitiveEnvironmentTokens are name segments that normally carry a secret
// rather than ordinary process configuration. Matching is segment-based so a
// harmless name such as AUTHOR or MONKEY is not redacted merely because it
// contains AUTH or KEY as a substring. The comparison itself is
// case-insensitive because providers are not consistent about environment
// variable capitalization, while ShellConfig.EnvPassthrough remains an exact
// host opt-in for the small number of commands that genuinely need a secret.
var sensitiveEnvironmentTokens = map[string]bool{
	"AUTH":        true,
	"CREDENTIAL":  true,
	"CREDENTIALS": true,
	"KEY":         true,
	"PASSWORD":    true,
	"PASSWD":      true,
	"SECRET":      true,
	"TOKEN":       true,
}

// secretLikeEnvironmentName reports whether name is shaped like a secret
// reference. It intentionally prefers false positives for names such as
// SSH_AUTH_SOCK over false negatives for provider API keys: shell commands are
// model-controlled even when the prompt is benign, while a user who needs one
// of these variables can explicitly pass it through ShellConfig.
func secretLikeEnvironmentName(name string) bool {
	// Environment formats occasionally include a bare name (meaning an empty
	// value on some platforms). The secret decision is about the name, not its
	// value, so strip the assignment suffix before tokenizing.
	if i := strings.IndexByte(name, '='); i >= 0 {
		name = name[:i]
	}
	for _, part := range strings.FieldsFunc(strings.ToUpper(name), func(r rune) bool {
		return r == '_' || r == '-' || r == '.'
	}) {
		if sensitiveEnvironmentTokens[part] {
			return true
		}
	}
	return false
}

// ShellEnvironment returns the environment visible to both foreground and
// managed background shells. Nil passthrough means the default scrubbed view;
// exact names in passthrough are restored before the scrub is applied. Valid
// overrides are then applied in sorted-key order, replacing any inherited
// variable of the same case-sensitive name. The returned slice is freshly
// allocated on every call so a process manager can retain it in a lease
// without aliasing later mutation of ShellConfig.
func ShellEnvironment(passthrough []string, overrides map[string]string) []string {
	allowed := make(map[string]bool, len(passthrough))
	for _, name := range passthrough {
		allowed[name] = true
	}
	validOverrides := make(map[string]string, len(overrides))
	overrideKeys := make([]string, 0, len(overrides))
	for name, value := range overrides {
		// exec environments cannot represent empty names, names containing '=',
		// or NUL bytes. Silently dropping malformed host configuration here is
		// safer than producing a nondeterministic start failure inside a sandbox
		// wrapper; valid topology overrides such as TMPDIR are unaffected.
		if name == "" || strings.ContainsAny(name, "=\x00") || strings.ContainsRune(value, 0) {
			continue
		}
		if _, exists := validOverrides[name]; !exists {
			overrideKeys = append(overrideKeys, name)
		}
		validOverrides[name] = value
	}
	sort.Strings(overrideKeys)
	env := os.Environ()
	out := make([]string, 0, len(env)+len(overrideKeys))
	for _, entry := range env {
		name := entry
		if i := strings.IndexByte(entry, '='); i >= 0 {
			name = entry[:i]
		}
		if _, replaced := validOverrides[name]; replaced {
			continue
		}
		if secretLikeEnvironmentName(name) && !allowed[name] {
			continue
		}
		out = append(out, entry)
	}
	for _, name := range overrideKeys {
		out = append(out, name+"="+validOverrides[name])
	}
	return out
}
