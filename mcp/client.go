package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/threads3/framework/tool"
	"github.com/threads3/framework/version"
)

// ClientName is the implementation name reported in clientInfo.
const ClientName = "threads3"

// ServerConfig describes one configured MCP server.
type ServerConfig struct {
	Name    string            `json:"-"`
	Command string            `json:"command,omitempty"`
	Args    []string          `json:"args,omitempty"`
	Env     map[string]string `json:"env,omitempty"`
	URL     string            `json:"url,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	// Auth authorizes HTTP requests (OAuth, per-user tokens); nil = the
	// static Headers only.
	Auth Authenticator `json:"-"`

	// Effect is the default effect for this server's tools; unset means
	// external_write (fail-safe for remote write-capable tools).
	Effect string `json:"effect,omitempty"`
	// ReadOnlyTools are glob patterns marking tools as read-only,
	// overriding Effect for matches.
	ReadOnlyTools []string `json:"read_only_tools,omitempty"`
	// TrustAnnotations allows the server's own readOnlyHint annotation
	// to downgrade a tool to read-only. Only enable for trusted servers:
	// annotations are untrusted metadata per the spec.
	TrustAnnotations bool `json:"trust_annotations,omitempty"`
	Disabled         bool `json:"disabled,omitempty"`

	// Project is true when this entry came from the untrusted-by-default
	// workspace config file.
	Project bool `json:"-"`
}

// discoverResult is the modern server/discover response.
type discoverResult struct {
	SupportedVersions []string        `json:"supportedVersions"`
	Capabilities      json.RawMessage `json:"capabilities,omitempty"`
	Instructions      string          `json:"instructions,omitempty"`
}

// initializeResult is the legacy initialize response.
type initializeResult struct {
	ProtocolVersion string          `json:"protocolVersion"`
	Capabilities    json.RawMessage `json:"capabilities"`
	ServerInfo      struct {
		Name    string `json:"name"`
		Version string `json:"version"`
	} `json:"serverInfo"`
	Instructions string `json:"instructions,omitempty"`
}

// ToolAnnotations is the server's untrusted annotation block on a tool.
type ToolAnnotations struct {
	ReadOnlyHint    bool   `json:"readOnlyHint,omitempty"`
	DestructiveHint bool   `json:"destructiveHint,omitempty"`
	IdempotentHint  bool   `json:"idempotentHint,omitempty"`
	OpenWorldHint   bool   `json:"openWorldHint,omitempty"`
	Title           string `json:"title,omitempty"`
}

// ToolDef is one server tool as decoded from tools/list.
type ToolDef struct {
	Name         string          `json:"name"`
	Title        string          `json:"title,omitempty"`
	Description  string          `json:"description,omitempty"`
	InputSchema  json.RawMessage `json:"inputSchema"`
	OutputSchema json.RawMessage `json:"outputSchema,omitempty"`
	Annotations  ToolAnnotations `json:"annotations,omitempty"`

	HeaderParams []HeaderParam `json:"-"`
}

// Server owns one MCP server's lifecycle: connection, era detection,
// tool listing, and (for stdio) process supervision with bounded
// restart. Era is cached for the lifetime of the process or origin per
// the spec.
type Server struct {
	cfg  ServerConfig
	logf func(string, ...any)

	mu          sync.Mutex
	tr          transport
	era         Era
	version     string
	tools       []ToolDef
	restarts    int
	maxRestarts int
	avail       bool
	closed      bool
	lastErr     string
}

const maxStdioRestarts = 3

// Options tune Server construction (mainly for tests).
type Options struct {
	// Log receives human-readable lifecycle lines; nil discards.
	Log func(format string, args ...any)
	// Stderr overrides stdio stderr capture; nil writes to a log file
	// under LogDir, or io.Discard when LogDir is empty.
	Stderr io.Writer
	// LogDir receives per-server stderr logs (mcp-<name>.log) when
	// Stderr is nil; empty means discard.
	LogDir string
	// ProbeTimeout bounds era detection; default 5s.
	ProbeTimeout time.Duration
	// HTTPClient overrides the HTTP client (tests).
	HTTPClient *http.Client
	// Env, when non-nil, is the complete stdio child environment
	// (replaces os.Environ inheritance); cfg.Env entries are appended
	// in both cases.
	Env []string
}

// Connect starts the server (spawning the subprocess for stdio),
// detects the era, performs any handshake and lists tools.
func Connect(ctx context.Context, cfg ServerConfig, opts Options) (*Server, error) {
	if cfg.Name == "" {
		return nil, fmt.Errorf("mcp: server name required")
	}
	if (cfg.Command == "") == (cfg.URL == "") {
		return nil, fmt.Errorf("mcp %s: exactly one of command or url is required", cfg.Name)
	}
	if opts.Log == nil {
		opts.Log = func(string, ...any) {}
	}
	if opts.ProbeTimeout <= 0 {
		opts.ProbeTimeout = 5 * time.Second
	}
	s := &Server{cfg: cfg, logf: opts.Log, maxRestarts: maxStdioRestarts}
	if err := s.connect(ctx, opts); err != nil {
		return nil, err
	}
	return s, nil
}

// connect dials, negotiates and lists tools, then (for stdio) arms the
// crash supervisor.
func (s *Server) connect(ctx context.Context, opts Options) error {
	c, err := s.dial(ctx, opts)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.tr = c.tr
	s.era = c.era
	s.version = c.version
	s.avail = true
	s.mu.Unlock()
	if err := s.refreshTools(ctx); err != nil {
		c.tr.close()
		return err
	}
	if c.wait != nil {
		go s.supervise(c.wait, c.waitErr, opts)
	}
	s.logf("mcp %s: connected (%s, %s, %d tools)", s.cfg.Name, s.era, s.version, s.ToolCount())
	return nil
}

// supervise waits for the stdio subprocess to die and kicks a bounded
// restart loop. A dead process marks the server unavailable until a
// respawn succeeds; after maxStdioRestarts failures it stays down.
func (s *Server) supervise(wait <-chan struct{}, waitErr func() error, opts Options) {
	<-wait
	err := waitErr()
	if err == nil {
		err = fmt.Errorf("exited")
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.avail = false
	s.lastErr = fmt.Sprintf("process exited: %v", err)
	s.mu.Unlock()
	go s.restartLoop(opts)
}

func (s *Server) restartLoop(opts Options) {
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return
		}
		if s.restarts >= s.maxRestarts {
			s.lastErr += "; restart budget exhausted"
			s.mu.Unlock()
			s.logf("mcp %s: unavailable after %d restarts", s.cfg.Name, s.maxRestarts)
			return
		}
		n := s.restarts + 1
		s.restarts = n
		s.mu.Unlock()
		s.logf("mcp %s: restarting (%d/%d)", s.cfg.Name, n, s.maxRestarts)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		err := s.connect(ctx, opts)
		cancel()
		if err == nil {
			return
		}
		s.mu.Lock()
		s.avail = false
		s.lastErr = fmt.Sprintf("restart failed: %v", err)
		s.mu.Unlock()
		s.logf("mcp %s: restart failed: %v", s.cfg.Name, err)
	}
}

// dial creates the transport and performs era detection + handshake.
func (s *Server) dial(ctx context.Context, opts Options) (*conn, error) {
	if s.cfg.Command != "" {
		return s.dialStdio(ctx, opts)
	}
	return s.dialHTTP(ctx, opts)
}

func (s *Server) dialStdio(ctx context.Context, opts Options) (*conn, error) {
	env := opts.Env
	if env == nil {
		env = os.Environ()
	}
	env = append([]string{}, env...)
	for k, v := range s.cfg.Env {
		env = append(env, k+"="+v)
	}
	var errW io.Writer = opts.Stderr
	if errW == nil && opts.LogDir != "" {
		_ = os.MkdirAll(opts.LogDir, 0o700)
		if f, err := os.OpenFile(filepath.Join(opts.LogDir, "mcp-"+sanitizeFileName(s.cfg.Name)+".log"),
			os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600); err == nil {
			errW = f
		}
	}
	if errW == nil {
		errW = io.Discard
	}
	tr, err := startStdioProcess(ctx, s.cfg.Command, s.cfg.Args, env, errW)
	if err != nil {
		return nil, fmt.Errorf("mcp %s: spawn: %w", s.cfg.Name, err)
	}

	// Era detection (stdio): server/discover with the discovery timeout.
	// A DiscoverResult or a recognized modern error identifies a modern
	// server; any other error or the timeout means legacy fallback.
	pctx, cancel := context.WithTimeout(ctx, opts.ProbeTimeout)
	res, rerr, err := tr.call(pctx, "server/discover", nil)
	cancel()
	switch {
	case err == nil && rerr == nil:
		var dr discoverResult
		if json.Unmarshal(res, &dr) != nil {
			tr.close()
			return nil, fmt.Errorf("mcp %s: malformed DiscoverResult", s.cfg.Name)
		}
		v := chooseModernVersion(dr.SupportedVersions)
		if v == "" {
			tr.close()
			return nil, fmt.Errorf("mcp %s: no mutually supported protocol version in %v", s.cfg.Name, dr.SupportedVersions)
		}
		tr.era, tr.version = EraModern, v
		return &conn{era: EraModern, version: v, tr: tr, wait: tr.done, waitErr: func() error { return tr.waitErr }}, nil
	case err == nil && rerr != nil && rerr.Code == errUnsupportedProtocol:
		v := chooseModernVersion(rerr.supportedVersions())
		if v == "" {
			tr.close()
			return nil, fmt.Errorf("mcp %s: server rejected %s and offered no usable version", s.cfg.Name, ProtoModern)
		}
		tr.era, tr.version = EraModern, v
		return &conn{era: EraModern, version: v, tr: tr, wait: tr.done, waitErr: func() error { return tr.waitErr }}, nil
	case err == nil && rerr != nil && isModernError(rerr.Code):
		tr.close()
		return nil, fmt.Errorf("mcp %s: modern server error: %s", s.cfg.Name, rerr)
	}
	// Any other error or the probe timeout: legacy fallback.
	return s.legacyInit(ctx, tr)
}

// legacyInit performs the initialize handshake + initialized
// notification shared by stdio and HTTP.
func (s *Server) legacyInit(ctx context.Context, tr transport) (*conn, error) {
	res, rerr, err := tr.call(ctx, "initialize", map[string]any{
		"protocolVersion": ProtoLegacy,
		"capabilities":    map[string]any{},
		"clientInfo":      map[string]string{"name": ClientName, "version": version.Version},
	})
	if err != nil {
		tr.close()
		return nil, fmt.Errorf("mcp %s: initialize: %w", s.cfg.Name, err)
	}
	if rerr != nil {
		tr.close()
		return nil, fmt.Errorf("mcp %s: initialize rejected: %s", s.cfg.Name, rerr)
	}
	var ir initializeResult
	if err := json.Unmarshal(res, &ir); err != nil {
		tr.close()
		return nil, fmt.Errorf("mcp %s: malformed InitializeResult", s.cfg.Name)
	}
	v := ir.ProtocolVersion
	if v == "" {
		v = ProtoLegacy
	}
	if st, ok := tr.(*stdioTransport); ok {
		st.era, st.version = EraLegacy, v
	}
	if err := tr.notify(ctx, "notifications/initialized", nil); err != nil {
		tr.close()
		return nil, fmt.Errorf("mcp %s: initialized notification: %w", s.cfg.Name, err)
	}
	var wait <-chan struct{}
	var waitErr func() error
	if st, ok := tr.(*stdioTransport); ok {
		wait = st.done
		waitErr = func() error { return st.waitErr }
	}
	return &conn{era: EraLegacy, version: v, tr: tr, wait: wait, waitErr: waitErr}, nil
}

func (s *Server) dialHTTP(ctx context.Context, opts Options) (*conn, error) {
	u, err := url.Parse(s.cfg.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, fmt.Errorf("mcp %s: invalid url %q", s.cfg.Name, s.cfg.URL)
	}
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{}
	}
	extra := make(http.Header, len(s.cfg.Headers))
	for k, v := range s.cfg.Headers {
		extra.Set(k, v)
	}
	tr := &httpTransport{
		url: s.cfg.URL, hc: hc, extra: extra, auth: s.cfg.Auth,
		era: EraModern, version: ProtoModern,
		origin: u.Host, logf: s.logf,
	}
	// Modern-first detection per the spec: send server/discover; a
	// DiscoverResult or recognized modern error (possibly in a 400
	// body) identifies a modern server; otherwise fall back to legacy.
	pctx, cancel := context.WithTimeout(ctx, opts.ProbeTimeout)
	tr.mu.Lock()
	tr.nextID++
	id := tr.nextID
	tr.mu.Unlock()
	res, rerr, err := tr.callOnce(pctx, id, "server/discover", map[string]any{})
	cancel()
	switch {
	case err == nil && rerr == nil:
		var dr discoverResult
		if json.Unmarshal(res, &dr) != nil {
			return nil, fmt.Errorf("mcp %s: malformed DiscoverResult", s.cfg.Name)
		}
		if v := chooseModernVersion(dr.SupportedVersions); v != "" {
			tr.mu.Lock()
			tr.version = v
			tr.mu.Unlock()
		}
		return &conn{era: EraModern, version: tr.version, tr: tr}, nil
	case err == nil && rerr != nil && rerr.Code == errUnsupportedProtocol:
		v := chooseModernVersion(rerr.supportedVersions())
		if v == "" {
			return nil, fmt.Errorf("mcp %s: server rejected %s and offered no usable version", s.cfg.Name, ProtoModern)
		}
		tr.mu.Lock()
		tr.version = v
		tr.mu.Unlock()
		return &conn{era: EraModern, version: v, tr: tr}, nil
	case err == nil && rerr != nil && isModernError(rerr.Code):
		return nil, fmt.Errorf("mcp %s: modern server error: %s", s.cfg.Name, rerr)
	}
	// Unrecognized error / non-JSON-RPC 400 body / transport failure on
	// the modern request: legacy fallback.
	tr.era = EraLegacy
	tr.reinit = func(ctx context.Context) error {
		_, err := s.legacyHTTPHandshake(ctx, tr)
		return err
	}
	ir, err := s.legacyHTTPHandshake(ctx, tr)
	if err != nil {
		return nil, err
	}
	return &conn{era: EraLegacy, version: ir.ProtocolVersion, tr: tr}, nil
}

// legacyHTTPHandshake runs initialize over streamable HTTP, captures the
// session id and sends notifications/initialized.
func (s *Server) legacyHTTPHandshake(ctx context.Context, tr *httpTransport) (*initializeResult, error) {
	tr.mu.Lock()
	tr.nextID++
	id := tr.nextID
	tr.mu.Unlock()
	res, rerr, err := tr.callOnce(ctx, id, "initialize", map[string]any{
		"protocolVersion": ProtoLegacy,
		"capabilities":    map[string]any{},
		"clientInfo":      map[string]string{"name": ClientName, "version": version.Version},
	})
	if err != nil {
		return nil, fmt.Errorf("mcp %s: initialize: %w", s.cfg.Name, err)
	}
	if rerr != nil {
		return nil, fmt.Errorf("mcp %s: initialize rejected: %s", s.cfg.Name, rerr)
	}
	var ir initializeResult
	if err := json.Unmarshal(res, &ir); err != nil {
		return nil, fmt.Errorf("mcp %s: malformed InitializeResult", s.cfg.Name)
	}
	tr.mu.Lock()
	tr.version = ir.ProtocolVersion
	if tr.version == "" {
		tr.version = ProtoLegacy
	}
	tr.mu.Unlock()
	if err := tr.notify(ctx, "notifications/initialized", nil); err != nil {
		return nil, fmt.Errorf("mcp %s: initialized notification: %w", s.cfg.Name, err)
	}
	return &ir, nil
}

// refreshTools performs paginated tools/list and validates schemas.
func (s *Server) refreshTools(ctx context.Context) error {
	s.mu.Lock()
	tr := s.tr
	s.mu.Unlock()
	var all []ToolDef
	cursor := ""
	for {
		params := map[string]any{}
		if cursor != "" {
			params["cursor"] = cursor
		}
		res, rerr, err := tr.call(ctx, "tools/list", params)
		if err != nil {
			return fmt.Errorf("mcp %s: tools/list: %w", s.cfg.Name, err)
		}
		if rerr != nil {
			return fmt.Errorf("mcp %s: tools/list rejected: %s", s.cfg.Name, rerr)
		}
		var page struct {
			Tools      []ToolDef `json:"tools"`
			NextCursor string    `json:"nextCursor"`
			ResultType string    `json:"resultType"`
		}
		if err := json.Unmarshal(res, &page); err != nil {
			return fmt.Errorf("mcp %s: malformed tools/list result", s.cfg.Name)
		}
		for _, td := range page.Tools {
			if td.Name == "" || !validJSONSchemaObject(td.InputSchema) {
				s.logf("mcp %s: dropping tool %q: missing name or non-object inputSchema", s.cfg.Name, td.Name)
				continue
			}
			hp, err := extractHeaderParams(td.InputSchema)
			if err != nil {
				s.logf("mcp %s: dropping tool %q: %v", s.cfg.Name, td.Name, err)
				continue
			}
			td.HeaderParams = hp
			if ht, ok := tr.(*httpTransport); ok {
				ht.setToolHeaders(td.Name, hp)
			}
			all = append(all, td)
		}
		if page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
	}
	// Deterministic order for registration and listings.
	sort.Slice(all, func(i, j int) bool { return all[i].Name < all[j].Name })
	s.mu.Lock()
	s.tools = all
	s.mu.Unlock()
	return nil
}

// validJSONSchemaObject enforces the spec requirement that tool input
// schemas be objects.
func validJSONSchemaObject(raw json.RawMessage) bool {
	var m map[string]any
	if len(raw) == 0 || json.Unmarshal(raw, &m) != nil {
		return false
	}
	if m == nil {
		return false
	}
	if t, ok := m["type"]; ok {
		return t == "object"
	}
	return true // type omitted is implicitly object-capable
}

// --- public accessors ---

// Name is the configured server name.
func (s *Server) Name() string { return s.cfg.Name }

// Config returns the (secret-expanded) server config. Callers must not
// put Env/Headers into logs or events.
func (s *Server) Config() ServerConfig { return s.cfg }

// Era reports the detected protocol era.
func (s *Server) Era() Era { s.mu.Lock(); defer s.mu.Unlock(); return s.era }

// Version is the negotiated protocol revision.
func (s *Server) Version() string { s.mu.Lock(); defer s.mu.Unlock(); return s.version }

// ToolCount is the number of advertised tools.
func (s *Server) ToolCount() int { s.mu.Lock(); defer s.mu.Unlock(); return len(s.tools) }

// ToolDefs returns the cached tool definitions.
func (s *Server) ToolDefs() []ToolDef {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]ToolDef(nil), s.tools...)
}

// Available reports whether the server can serve calls right now:
// it additionally checks transport liveness so a just-crashed stdio
// subprocess is not reported available before the supervisor runs.
func (s *Server) Available() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.avail && !s.closed && s.tr != nil && s.tr.alive()
}

// StatusLine is a one-line human status for `mcp ls`.
func (s *Server) StatusLine() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.closed:
		return "closed"
	case s.avail:
		return "ok"
	default:
		if s.lastErr != "" {
			return "unavailable (" + s.lastErr + ")"
		}
		return "unavailable"
	}
}

// CallTool invokes one server tool and returns the mapped result.
func (s *Server) CallTool(ctx context.Context, name string, args map[string]any) (tool.Result, error) {
	s.mu.Lock()
	tr, avail := s.tr, s.avail && !s.closed && s.tr != nil && s.tr.alive()
	s.mu.Unlock()
	if !avail {
		return tool.TextResult("MCP server "+s.cfg.Name+" is unavailable", true), nil
	}
	res, rerr, err := tr.call(ctx, "tools/call", map[string]any{
		"name": name, "arguments": args,
	})
	if err != nil {
		return tool.Result{}, fmt.Errorf("mcp %s: tools/call %s: %w", s.cfg.Name, name, err)
	}
	if rerr != nil {
		return tool.TextResult(fmt.Sprintf("MCP error %d: %s", rerr.Code, rerr.Message), true), nil
	}
	return mapCallResult(s.cfg.Name, name, res)
}

// Close shuts the server down (killing a stdio subprocess).
func (s *Server) Close() {
	s.mu.Lock()
	s.closed = true
	tr := s.tr
	s.mu.Unlock()
	if tr != nil {
		tr.close()
	}
}

func sanitizeFileName(s string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' {
			return r
		}
		return '_'
	}, s)
}
