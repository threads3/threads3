package serve

import (
	"fmt"

	"github.com/threads3/threads3/ext"
)

// Surface is one optional protocol surface of a server.
type Surface string

const (
	SurfaceREST      Surface = "rest"
	SurfaceResponses Surface = "responses"
	SurfaceAGUI      Surface = "ag-ui"
	SurfaceA2A       Surface = "a2a"
	SurfaceJSONRPC   Surface = "json-rpc"
	SurfaceTriggers  Surface = "triggers"
	SurfaceACP       Surface = "acp"
	SurfaceDev       Surface = "dev"
)

var surfaceRows = map[Surface]string{
	SurfaceREST:      "threads3/serve/rest",
	SurfaceResponses: "threads3/serve/responses",
	SurfaceAGUI:      "threads3/serve/ag-ui",
	SurfaceA2A:       "threads3/serve/a2a",
	SurfaceJSONRPC:   "threads3/serve/json-rpc",
	SurfaceTriggers:  "threads3/serve/triggers",
	SurfaceACP:       "threads3/serve/acp",
	SurfaceDev:       "threads3/serve/dev",
}

func profileRow(surface Surface) ext.Row {
	return ext.Row{ID: "serve/" + string(surface), Use: surfaceRows[surface]}
}

// PresetProfile returns one of the service composition presets: server,
// headless, sdk, acp or minimal. Profiles are ext layers; hosts may compose
// project and user layers before applying them to Config.
func PresetProfile(name string) (ext.Layer, error) {
	var surfaces []Surface
	switch name {
	case "server":
		surfaces = []Surface{SurfaceREST, SurfaceResponses, SurfaceAGUI, SurfaceA2A, SurfaceJSONRPC, SurfaceTriggers, SurfaceACP}
	case "headless":
		surfaces = nil
	case "sdk":
		surfaces = []Surface{SurfaceJSONRPC}
	case "acp":
		surfaces = []Surface{SurfaceACP}
	case "minimal":
		surfaces = []Surface{SurfaceREST}
	default:
		return ext.Layer{}, fmt.Errorf("serve: unknown preset profile %q", name)
	}
	l := ext.Layer{Name: name}
	for _, surface := range surfaces {
		l.Extensions = append(l.Extensions, profileRow(surface))
	}
	return l, nil
}

// ApplyProfile composes ext layers and enables the service surfaces they
// select. Unknown rows are rejected so a misspelled protocol row is not
// silently ignored. ACP is a stdio surface selected here and started by
// ServeACP; the other selected surfaces affect Handler.
func ApplyProfile(cfg *Config, layers ...ext.Layer) error {
	rows, err := ext.Compose(layers...)
	if err != nil {
		return err
	}
	byUse := map[string]Surface{}
	for surface, use := range surfaceRows {
		byUse[use] = surface
	}
	cfg.Surfaces = make([]Surface, 0, len(rows))
	for _, row := range rows {
		if !row.On() {
			continue
		}
		surface, ok := byUse[row.Use]
		if !ok {
			return fmt.Errorf("serve: unsupported profile row %q uses %q", row.ID, row.Use)
		}
		cfg.Surfaces = append(cfg.Surfaces, surface)
	}
	return nil
}

func (s *Server) surfaceEnabled(surface Surface) bool {
	if s.cfg.Surfaces == nil {
		return surface != SurfaceDev
	}
	for _, enabled := range s.cfg.Surfaces {
		if enabled == surface {
			return true
		}
	}
	return false
}
