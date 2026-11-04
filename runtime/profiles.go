package runtime

import (
	"path"
	"strings"

	"github.com/threads3/framework/model"
)

// ModelProfile adapts requests to a model (design 21 T6, compare Deep Agents
// "harness profiles"): when Match — a glob on "provider/model" or on the
// model id — names the model a turn uses, SystemAppend is added to the
// system prompt and ToolDescriptions replace the named tools' descriptions.
// Request-only: nothing is persisted, so recovery and fallbacks re-derive it.
type ModelProfile struct {
	Match            string            `json:"match"`
	SystemAppend     string            `json:"system_append,omitempty"`
	ToolDescriptions map[string]string `json:"tool_descriptions,omitempty"`
}

func (p ModelProfile) matches(info model.Info) bool {
	for _, k := range []string{info.Provider + "/" + info.Model, info.Model} {
		if ok, _ := path.Match(p.Match, k); ok {
			return true
		}
	}
	return false
}

// applyProfiles applies every matching profile, in order, to req.
func applyProfiles(ps []ModelProfile, m model.Model, req *model.Request) {
	if len(ps) == 0 || m == nil {
		return
	}
	info := m.Info()
	for _, p := range ps {
		if !p.matches(info) {
			continue
		}
		if s := strings.TrimSpace(p.SystemAppend); s != "" {
			req.System = strings.TrimRight(req.System, "\n") + "\n\n" + s
		}
		for i := range req.Tools {
			if d, ok := p.ToolDescriptions[req.Tools[i].Name]; ok && d != "" {
				req.Tools[i].Description = d
			}
		}
	}
}
