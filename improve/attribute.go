package improve

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/threads3/threads3/assets"
)

var slugRe = regexp.MustCompile(`[^a-z0-9_-]+`)

// IssueCluster is a deterministic attribution of related signals to one
// improvable asset. Target uses kind/name only; versions are resolved when a
// candidate is evaluated or published.
type IssueCluster struct {
	ID      string     `json:"id"`
	Target  assets.Ref `json:"target"`
	Signals []Signal   `json:"signals"`
	Weight  float64    `json:"weight"`
	Summary string     `json:"summary"`
}

// AssetKey is the canonical map key for a kind/name pair.
func AssetKey(kind, name string) string { return kind + "/" + name }

// DefaultPromptName is the asset naming convention used by the CLI.
func DefaultPromptName(agent string) string {
	return sanitizeName(agent) + "/system"
}

// DefaultToolName is the asset naming convention used by the CLI.
func DefaultToolName(agent, tool string) string {
	return sanitizeName(agent) + "/tools/" + sanitizeName(tool)
}

func sanitizeName(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	s = slugRe.ReplaceAllString(s, "-")
	s = strings.Trim(s, "-")
	if len(s) > 80 {
		s = strings.Trim(s[:80], "-")
	}
	if s == "" {
		return "agent"
	}
	return s
}

// Attribute groups signals by target asset. Explicit Signal.Asset overrides
// are honored. Tool failures default to <agent>/tools/<tool>; all other
// evidence defaults to the agent's system prompt asset.
func Attribute(agent string, signals []Signal, prompt string, toolNames map[string]string) []IssueCluster {
	if prompt == "" {
		prompt = DefaultPromptName(agent)
	}
	type acc struct {
		ref     assets.Ref
		signals []Signal
		weight  float64
	}
	groups := map[string]*acc{}
	for _, s := range signals {
		kind, name := "prompt", prompt
		if s.Asset != "" {
			parts := strings.SplitN(s.Asset, "/", 2)
			if len(parts) == 2 && parts[0] != "" && parts[1] != "" {
				kind, name = parts[0], parts[1]
			}
		} else if s.Tool != "" && s.Kind != SignalPositive {
			kind = "tool_desc"
			name = DefaultToolName(agent, s.Tool)
			if toolNames != nil && toolNames[s.Tool] != "" {
				name = toolNames[s.Tool]
			}
		}
		key := AssetKey(kind, name)
		a := groups[key]
		if a == nil {
			a = &acc{ref: assets.Ref{Kind: kind, Name: name}}
			groups[key] = a
		}
		a.signals = append(a.signals, s)
		a.weight += s.Weight
	}
	out := make([]IssueCluster, 0, len(groups))
	for key, a := range groups {
		sort.SliceStable(a.signals, func(i, j int) bool {
			if !a.signals[i].Time.Equal(a.signals[j].Time) {
				return a.signals[i].Time.Before(a.signals[j].Time)
			}
			return a.signals[i].Entry < a.signals[j].Entry
		})
		sum := sha256.Sum256([]byte(key))
		out = append(out, IssueCluster{
			ID:      hex.EncodeToString(sum[:8]),
			Target:  a.ref,
			Signals: append([]Signal(nil), a.signals...),
			Weight:  a.weight,
			Summary: summarizeCluster(a.signals),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Weight != out[j].Weight {
			return out[i].Weight > out[j].Weight
		}
		return AssetKey(out[i].Target.Kind, out[i].Target.Name) < AssetKey(out[j].Target.Kind, out[j].Target.Name)
	})
	return out
}

func summarizeCluster(signals []Signal) string {
	counts := map[string]int{}
	for _, s := range signals {
		counts[s.Kind]++
	}
	keys := make([]string, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s×%d", k, counts[k]))
	}
	return strings.Join(parts, ", ")
}
