package mcp

import (
	"crypto/sha256"
	"encoding/hex"
	"path"
	"strings"

	"github.com/threads3/framework/tool"
)

// maxToolNameLen matches the model adapters' tool-name limit; names over
// the cap are truncated with a hash suffix to stay unique.
const maxToolNameLen = 64

// ToolName renders the registered name for a server tool:
// mcp__<server>__<tool>, non [a-zA-Z0-9_-] characters replaced by "_",
// truncated at 64 chars with a hash suffix.
func ToolName(server, toolName string) string {
	raw := "mcp__" + sanitize(server) + "__" + sanitize(toolName)
	if len(raw) <= maxToolNameLen {
		return raw
	}
	sum := sha256.Sum256([]byte(raw))
	suffix := "_" + hex.EncodeToString(sum[:4])
	return raw[:maxToolNameLen-len(suffix)] + suffix
}

func sanitize(s string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z',
			r >= '0' && r <= '9', r == '_', r == '-':
			return r
		}
		return '_'
	}, s)
}

// EffectFor resolves a tool's declared effect: explicit read_only_tools
// globs win, then trust_annotations+readOnlyHint, then the configured
// default, then external_write (fail-safe).
func (c ServerConfig) EffectFor(def ToolDef) tool.Effect {
	for _, pat := range c.ReadOnlyTools {
		if ok, _ := path.Match(pat, def.Name); ok {
			return tool.EffectReadOnly
		}
	}
	if c.TrustAnnotations && def.Annotations.ReadOnlyHint {
		return tool.EffectReadOnly
	}
	switch tool.Effect(c.Effect) {
	case tool.EffectReadOnly:
		return tool.EffectReadOnly
	case tool.EffectWorkspaceWrite:
		return tool.EffectWorkspaceWrite
	case tool.EffectExec:
		return tool.EffectExec
	}
	return tool.EffectExternalWrite
}
