package remote

import (
	"context"
	"slices"
	"strings"

	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/tool"
)

// Route sends the environments whose name is Prefix or starts with
// Prefix+":" to Exec; a nil Exec answers with Missing (an unconfigured
// backend), never falling through to another executor — nor to a local
// run of Tools, the tools the backend would execute.
type Route struct {
	Prefix  string
	Exec    runtime.RemoteExecutor
	Missing string
	Tools   []string
}

// Router dispatches remote-environment tool calls by environment name;
// other environments go to Default (device ids → the Hub).
type Router struct {
	Routes  []Route
	Default runtime.RemoteExecutor
}

func (r Router) route(env string) (Route, bool) {
	for _, rt := range r.Routes {
		if env == rt.Prefix || strings.HasPrefix(env, rt.Prefix+":") {
			return rt, true
		}
	}
	return Route{}, false
}

// Handles reports a tool any backend executes remotely.
func (r Router) Handles(name string) bool {
	for _, rt := range r.Routes {
		if rt.Exec != nil && rt.Exec.Handles(name) {
			return true
		}
	}
	return r.Default != nil && r.Default.Handles(name)
}

// HandlesIn implements runtime.EnvRemoteExecutor: a routed environment's
// own backend decides (an unconfigured one claims its Tools, so they fail
// with Missing instead of running locally), others the Default.
func (r Router) HandlesIn(env, name string) bool {
	if rt, ok := r.route(env); ok {
		if rt.Exec == nil {
			return slices.Contains(rt.Tools, name)
		}
		return rt.Exec.Handles(name)
	}
	return r.Default != nil && r.Default.Handles(name)
}

// Execute implements runtime.RemoteExecutor.
func (r Router) Execute(ctx context.Context, scope, env string, spec tool.Spec, c tool.Call) (tool.Result, error) {
	ex := r.Default
	if rt, ok := r.route(env); ok {
		if rt.Exec == nil {
			msg := rt.Missing
			if msg == "" {
				msg = "no executor configured for environment " + env
			}
			return tool.TextResult("capability_missing: "+msg, true), nil
		}
		ex = rt.Exec
	}
	if ex == nil || !ex.Handles(spec.Name) {
		return tool.TextResult("capability_missing: tool "+spec.Name+" is not available in environment "+env, true), nil
	}
	return ex.Execute(ctx, scope, env, spec, c)
}
