package coding

import (
	"os"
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

// shellEnvironment returns the environment visible to both foreground and
// managed background shells. Nil Passthrough means the default scrubbed view;
// exact names in passthrough are restored before the scrub is applied. The
// returned slice is freshly allocated on every call so a process manager can
// retain it in a lease without aliasing later mutation of ShellConfig.
func shellEnvironment(passthrough []string) []string {
	allowed := make(map[string]bool, len(passthrough))
	for _, name := range passthrough {
		allowed[name] = true
	}
	env := os.Environ()
	out := make([]string, 0, len(env))
	for _, entry := range env {
		name := entry
		if i := strings.IndexByte(entry, '='); i >= 0 {
			name = entry[:i]
		}
		if secretLikeEnvironmentName(name) && !allowed[name] {
			continue
		}
		out = append(out, entry)
	}
	return out
}
