// Package sandboxes wires the remote sandbox providers configured in the
// environment into the engine (remote.Router routes by
// agent.Definition.Environment: "e2b", "docker", "daytona", "runloop",
// each also ":net" for network access). Modal lives in its own module
// (integrations/sandbox/modal): add its route with
// remotebox.NewExecutor(remotebox.Config{Driver: modal.New(…)}).
package sandboxes

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/threads3/framework/integrations/sandbox/daytona"
	"github.com/threads3/framework/integrations/sandbox/docker"
	"github.com/threads3/framework/integrations/sandbox/e2b"
	"github.com/threads3/framework/integrations/sandbox/remotebox"
	"github.com/threads3/framework/integrations/sandbox/runloop"
	"github.com/threads3/framework/remote"
)

// Options tune every executor.
type Options struct {
	Idle    time.Duration // default 10m
	Max     int           // per provider, default 20
	Workdir string        // default /home/user/workspace
	Log     *slog.Logger
}

// Routes returns a route per provider: an executor when configured, else
// a capability_missing answer naming what to set. close stops the
// executors (kills their sandboxes).
//
//	e2b      E2B_API_KEY (E2B_API_URL, E2B_SANDBOX_URL, E2B_TEMPLATE)
//	docker   THREADS3_DOCKER_SANDBOX=1 (THREADS3_CONTAINER_CLI, THREADS3_DOCKER_IMAGE)
//	daytona  DAYTONA_API_KEY (DAYTONA_API_URL, DAYTONA_SNAPSHOT, DAYTONA_TARGET)
//	runloop  RUNLOOP_API_KEY (RUNLOOP_BASE_URL, RUNLOOP_BLUEPRINT, RUNLOOP_OFFLINE_POLICY)
func Routes(getenv func(string) string, o Options) (routes []remote.Route, close func()) {
	client := &http.Client{Timeout: 15 * time.Minute}
	var execs []*remotebox.Executor
	add := func(env, missing string, d remotebox.Driver) {
		r := remote.Route{Prefix: env, Missing: missing, Tools: remotebox.Tools}
		if d != nil {
			x := remotebox.NewExecutor(remotebox.Config{Driver: d, Idle: o.Idle, Max: o.Max, Workdir: o.Workdir, Log: o.Log})
			execs = append(execs, x)
			r.Exec = x
		}
		routes = append(routes, r)
	}
	var d remotebox.Driver
	if key := getenv("E2B_API_KEY"); key != "" {
		d = e2b.Driver(&e2b.Client{APIKey: key, APIURL: getenv("E2B_API_URL"), SandboxURL: getenv("E2B_SANDBOX_URL"), HTTP: client}, getenv("E2B_TEMPLATE"))
	}
	add(e2b.Environment, "E2B is not configured: set E2B_API_KEY", d)
	d = nil
	if getenv("THREADS3_DOCKER_SANDBOX") == "1" {
		d = docker.New(docker.Config{Binary: getenv("THREADS3_CONTAINER_CLI"), Image: getenv("THREADS3_DOCKER_IMAGE")})
	}
	add(docker.Environment, "Docker sandboxes are not enabled: set THREADS3_DOCKER_SANDBOX=1 (docker or podman on PATH)", d)
	d = nil
	if key := getenv("DAYTONA_API_KEY"); key != "" {
		d = daytona.New(daytona.Config{APIKey: key, APIURL: getenv("DAYTONA_API_URL"), Snapshot: getenv("DAYTONA_SNAPSHOT"), Target: getenv("DAYTONA_TARGET"), HTTPClient: client})
	}
	add(daytona.Environment, "Daytona is not configured: set DAYTONA_API_KEY", d)
	d = nil
	if key := getenv("RUNLOOP_API_KEY"); key != "" {
		d = runloop.New(runloop.Config{APIKey: key, BaseURL: getenv("RUNLOOP_BASE_URL"), Blueprint: getenv("RUNLOOP_BLUEPRINT"), OfflinePolicy: getenv("RUNLOOP_OFFLINE_POLICY"), HTTPClient: client})
	}
	add(runloop.Environment, "Runloop is not configured: set RUNLOOP_API_KEY", d)
	return routes, func() {
		for _, x := range execs {
			x.Close()
		}
	}
}
