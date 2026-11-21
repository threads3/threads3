// Package serve puts deep agents built in Go behind the framework's HTTP
// API (and optionally A2A) in one call — design 24's "serve a code agent":
// the agents are registered on a local engine by name
// (deep.EngineAgent), so runs get the engine's durability, approvals,
// budgets and events, and every protocol that serves engine agents serves
// them.
package serve

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/threads3/threads3/a2a"
	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/provider"
	"github.com/threads3/threads3/local"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/server"
	"github.com/threads3/threads3/version"
)

// Config configures New / Run.
type Config struct {
	// Workspace is the engine's working directory (default: current
	// working directory); StateDir defaults to <Workspace>/.threads3.
	Workspace, StateDir string
	// Model is the default model; when nil and ModelSpec is set,
	// provider.Open(ModelSpec) resolves it. Models are extra named models
	// (EngineAgent.Model).
	Model     model.Model
	ModelSpec string
	Models    map[string]model.Model
	// Agents are the code agents served, by name (see Agent / AgentWithModel).
	Agents map[string]deep.EngineAgent
	// Policy applies to every agent's runs (default: suggest — writes and
	// commands wait for approval).
	Policy policy.Config
	// Token is the bearer token of the HTTP API (required).
	Token string
	// A2A names the agent served over A2A at /a2a/v1 ("" = none); URL is
	// the externally reachable base URL for its card.
	A2A, URL string
	// Local tunes the engine before it opens (NoMCP, Engine options, ...).
	Local func(*local.Config)
}

// Agent builds a deep.EngineAgent entry for Config.Agents using the
// server's default model.
func Agent(opts ...deep.Option) deep.EngineAgent {
	return deep.EngineAgent{Options: opts}
}

// AgentWithModel builds a deep.EngineAgent entry bound to a named model
// from Config.Models.
func AgentWithModel(modelName string, opts ...deep.Option) deep.EngineAgent {
	return deep.EngineAgent{Model: modelName, Options: opts}
}

// Server is an open engine with its HTTP handler.
type Server struct {
	Client  *local.Client
	handler http.Handler
}

// New opens the engine with the agents and builds the handler.
func New(ctx context.Context, cfg Config) (*Server, error) {
	if cfg.Token == "" {
		return nil, errors.New("serve: Token is required")
	}
	if len(cfg.Agents) == 0 {
		return nil, errors.New("serve: no agents")
	}
	if _, ok := cfg.Agents[cfg.A2A]; cfg.A2A != "" && !ok {
		return nil, fmt.Errorf("serve: A2A agent %q is not in Agents", cfg.A2A)
	}
	if cfg.Workspace == "" {
		wd, err := os.Getwd()
		if err != nil {
			return nil, fmt.Errorf("serve: resolve workspace: %w", err)
		}
		cfg.Workspace = wd
	}
	if cfg.Model == nil && cfg.ModelSpec != "" {
		m, err := provider.Open(cfg.ModelSpec)
		if err != nil {
			return nil, err
		}
		cfg.Model = m
	}
	pol := cfg.Policy
	if pol.Mode == "" {
		pol.Mode = policy.ModeSuggest
	}
	lc := local.Config{Workspace: cfg.Workspace, StateDir: cfg.StateDir, Model: cfg.Model, Models: cfg.Models, DeepAgents: cfg.Agents}
	if cfg.Local != nil {
		cfg.Local(&lc)
	}
	cli, err := local.Open(ctx, lc)
	if err != nil {
		return nil, err
	}
	defs := map[string]agent.Definition{}
	for name, a := range cfg.Agents {
		defs[name] = deep.EngineDefinition(name, a, pol)
	}
	sc := server.Config{Engine: cli.Engine, Token: cfg.Token, Agents: defs}
	if cfg.A2A != "" {
		sc.A2A = a2a.New(a2a.Config{Engine: cli.Engine, Agent: defs[cfg.A2A], Name: cfg.A2A, Version: version.Version,
			URL: strings.TrimRight(cfg.URL, "/") + "/a2a/v1"})
	}
	return &Server{Client: cli, handler: server.New(sc)}, nil
}

// Handler serves the HTTP API (mount it in your own server).
func (s *Server) Handler() http.Handler { return s.handler }

// Close shuts the engine down (runs in flight resume at the next open).
func (s *Server) Close() error { return s.Client.Close() }

// Run serves on addr until ctx ends ("" = 127.0.0.1:7433). ready, when set,
// gets the listening address (addr may use port 0).
func Run(ctx context.Context, addr string, cfg Config, ready func(addr string)) error {
	if addr == "" {
		addr = "127.0.0.1:7433"
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	if cfg.URL == "" {
		cfg.URL = "http://" + ln.Addr().String()
	}
	s, err := New(ctx, cfg)
	if err != nil {
		ln.Close()
		return err
	}
	defer s.Close()
	hs := &http.Server{Handler: s.handler, ReadHeaderTimeout: 10 * time.Second}
	errCh := make(chan error, 1)
	go func() { errCh <- hs.Serve(ln) }()
	if ready != nil {
		ready(ln.Addr().String())
	}
	select {
	case <-ctx.Done():
		sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return hs.Shutdown(sctx)
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}
