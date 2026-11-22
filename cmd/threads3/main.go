// Command threads3 is the local CLI entrypoint: it opens a local client,
// streams a run's events to the terminal, handles approval/reconcile
// prompts and supports a REPL, run listing and resume.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/client"
	"github.com/threads3/threads3/engine"
	"github.com/threads3/threads3/internal/clip"
	"github.com/threads3/threads3/local"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/presets"
	"github.com/threads3/threads3/sandbox"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/store"
)

const usage = `threads3 — durable coding agent

usage:
  threads3 [flags] [prompt ...]     run a prompt (no prompt = REPL on one task)
  threads3 -json [prompt ...]       stream run events as JSON lines (CI);
                                  approvals still prompt on stderr; exit 1 on failure
  threads3 version                print the framework version and Go toolchain
  threads3 serve [serve flags]    start the HTTP/SSE server (agent "coding")
  threads3 research [--corpus DIR] "question"   general deep research with verifiable citations
  threads3 device --server URL --token-file F -w DIR   run this machine as a remote environment
  threads3 devices --remote URL --token-file F add NAME|ls|rm ID
  threads3 triggers --remote URL --token-file F add NAME --cron SPEC|--webhook "prompt" | ls | rm ID
  threads3 runs ls                list recent runs
  threads3 runs show <id>         show a run's record/messages/calls
  threads3 resume <id>            re-attach to a run and keep handling it
  threads3 memory ls [--kind K]   list long-term memories
  threads3 memory rm <id>         delete a memory entry
  threads3 mcp ls                 list configured MCP servers
  threads3 mcp trust              trust this workspace's mcp.json
  threads3 hooks ls               list configured tool hooks
  threads3 hooks trust            trust this workspace's hooks.json
  threads3 inspect threads|state|history|serve   read kernel threads of <state-dir>/deep.db (time travel: -checkpoint)

remote mode: --remote URL [--token-file F] works for run/repl/resume/runs.

flags:
`

// stdin is the single shared reader; wrapping os.Stdin in multiple
// bufio readers lets one reader steal another's buffered input.
var stdin = bufio.NewReader(os.Stdin)

// signal handling: one process-level goroutine routes Ctrl-C to the
// current run; a second Ctrl-C exits.
var sig struct {
	mu        sync.Mutex
	runID     string
	be        Backend
	cancelled bool
	started   bool
}

func watchSignals() {
	sig.mu.Lock()
	if sig.started {
		sig.mu.Unlock()
		return
	}
	sig.started = true
	sig.mu.Unlock()
	ch := make(chan os.Signal, 2)
	signal.Notify(ch, os.Interrupt, syscall.SIGTERM)
	go func() {
		for range ch {
			sig.mu.Lock()
			runID, be := sig.runID, sig.be
			if runID != "" && !sig.cancelled {
				sig.cancelled = true
				sig.mu.Unlock()
				fmt.Println("\ncancelling run… (ctrl-c again to exit)")
				go be.Cancel(context.Background(), runID)
				continue
			}
			sig.mu.Unlock()
			fmt.Println("\nexit")
			os.Exit(2)
		}
	}()
}

func setCurrent(be Backend, runID string) {
	sig.mu.Lock()
	sig.be, sig.runID, sig.cancelled = be, runID, false
	sig.mu.Unlock()
}

func clearCurrent() {
	sig.mu.Lock()
	sig.be, sig.runID, sig.cancelled = nil, "", false
	sig.mu.Unlock()
}

// codingDef is the default CLI agent definition (registered on the
// server as agent "coding"). extraTools are dynamically registered
// tool names (MCP server tools) discovered after local.Open.
func codingDef(mode string, sb sandbox.Mode, extraTools ...string) agent.Definition {
	return presets.CodingDefinition(policy.Mode(mode), sb, extraTools...)
}

// parseSandbox validates the --sandbox flag value.
func parseSandbox(v string) sandbox.Mode {
	switch sandbox.Mode(v) {
	case sandbox.ModeNone, sandbox.ModeReadOnly, sandbox.ModeWorkspaceWrite:
		return sandbox.Mode(v)
	default:
		fatal(fmt.Errorf("invalid --sandbox %q (want none|read-only|workspace-write)", v))
		return ""
	}
}

// sandboxRoots are extra writable roots granted to workspace-write
// sandboxes so typical dev commands keep working inside them: the Go
// build and module caches (when set via env) plus the user cache dir.
func sandboxRoots() []string { return presets.SandboxRoots() }

func main() {
	fs := flag.NewFlagSet("threads3", flag.ExitOnError)
	fs.Usage = func() {
		fmt.Fprint(os.Stderr, usage)
		fs.PrintDefaults()
	}
	provider := fs.String("provider", "", "anthropic | openai | <compat name>")
	modelName := fs.String("m", "", "model name (THREADS3_MODEL)")
	baseURL := fs.String("base-url", "", "api base url (OPENAI_BASE_URL)")
	openaiAPI := fs.String("openai-api", "", "openai wire api: chat|responses (THREADS3_OPENAI_API; default responses for api.openai.com, chat for custom base urls)")
	workspace := fs.String("w", ".", "workspace dir")
	stateDir := fs.String("state-dir", "", "state dir (default <workspace>/.threads3)")
	mode := fs.String("mode", "auto-edit", "policy mode: suggest|auto-edit|full-auto|plan")
	sandboxFlag := fs.String("sandbox", "workspace-write", "sandbox mode: none|read-only|workspace-write")
	scope := fs.String("scope", "local", "tenant scope")
	remote := fs.String("remote", "", "server URL (http://host:port) — use a remote threads3 serve instead of opening local state")
	tokenFile := fs.String("token-file", "", "bearer token file for --remote")
	env := fs.String("env", "", "remote device id to execute on (--remote only; see `threads3 devices`)")
	jsonOut := fs.Bool("json", false, "print run events as JSON lines on stdout (CI/headless); prompts go to stderr, exit code reflects the run")
	fs.Parse(os.Args[1:])
	args := fs.Args()
	sbMode := parseSandbox(*sandboxFlag)

	if len(args) > 0 && args[0] == "version" {
		fmt.Println(versionLine())
		return
	}
	if len(args) > 0 && args[0] == "new" {
		newCmd(args[1:])
		return
	}
	if len(args) > 0 && args[0] == "serve" {
		serveCmd(args[1:])
		return
	}
	if len(args) > 0 && args[0] == "device" {
		deviceCmd(args[1:])
		return
	}
	if len(args) > 0 && args[0] == "devices" {
		devicesCmd(args[1:])
		return
	}
	if len(args) > 0 && args[0] == "triggers" {
		triggersCmd(args[1:])
		return
	}
	if len(args) > 0 && args[0] == "research" {
		researchCmd(args[1:])
		return
	}
	if len(args) > 0 && args[0] == "acp" {
		acpCmd(args[1:])
		return
	}
	// Store-level subcommands don't need a provider or an engine.
	if len(args) > 0 && (args[0] == "memory" || args[0] == "mcp" || args[0] == "hooks" || args[0] == "inspect") {
		ws, err := filepath.Abs(*workspace)
		if err != nil {
			fatal(err)
		}
		sd := *stateDir
		if sd == "" {
			sd = filepath.Join(ws, ".threads3")
		}
		switch args[0] {
		case "memory":
			memoryCmd(args[1:], sd)
		case "mcp":
			mcpCmd(args[1:], ws)
		case "hooks":
			hooksCmd(args[1:], ws)
		case "inspect":
			inspectCmd(args[1:], sd)
		}
		return
	}

	var be Backend
	var closeBackend func() error
	var localCli *local.Client
	if *remote != "" {
		token := ""
		if *tokenFile != "" {
			b, err := os.ReadFile(*tokenFile)
			if err != nil {
				fatal(fmt.Errorf("read --token-file: %w", err))
			}
			token = strings.TrimSpace(string(b))
		}
		be = client.New(*remote, token)
		closeBackend = func() error { return nil }
		fmt.Printf("threads3 | mode=%s | remote=%s\n", *mode, *remote)
	} else {
		spec, err := presets.ResolveProvider(os.Getenv, *provider, *modelName, *baseURL, *openaiAPI)
		if err != nil {
			fatal(err)
		}
		ws, err := filepath.Abs(*workspace)
		if err != nil {
			fatal(err)
		}
		cli, err := local.Open(context.Background(), local.Config{
			Workspace: ws, StateDir: *stateDir,
			Model:  presets.BuildModel(spec),
			Coding: true, Engine: engine.Config{SandboxRoots: sandboxRoots()},
		})
		if err != nil {
			fatal(err)
		}
		be = cli.Engine
		localCli = cli
		closeBackend = cli.Close
		fmt.Printf("threads3 | mode=%s | workspace=%s | %s\n", *mode, ws, spec.Describe())
		fmt.Printf("sandbox: %s\n", sandbox.Describe(sandbox.Default(), sbMode, false))
		for _, line := range cli.MCPLines() {
			fmt.Println(line)
		}
	}
	defer closeBackend()

	ctx := engine.WithScope(context.Background(), *scope)
	var def agent.Definition
	if localCli != nil {
		def = codingDef(*mode, sbMode, localCli.MCPToolNames()...)
	} else {
		def = codingDef(*mode, sbMode)
	}
	if *env != "" {
		if *remote == "" {
			fatal(fmt.Errorf("--env requires --remote (devices attach to a threads3 server)"))
		}
		def.Environment = *env
	}

	switch {
	case len(args) >= 2 && args[0] == "runs" && args[1] == "ls":
		runsLs(ctx, be)
	case len(args) >= 3 && args[0] == "runs" && args[1] == "show":
		runsShow(ctx, be, args[2])
	case len(args) >= 2 && args[0] == "resume":
		session(ctx, be, args[1], *jsonOut)
	case len(args) > 0:
		ref, err := be.Submit(ctx, engine.SubmitRequest{
			Definition: def, Input: engine.TextInput(strings.Join(args, " "))})
		if err != nil {
			fatal(err)
		}
		session(ctx, be, ref.RunID, *jsonOut)
	default:
		repl(ctx, be, def)
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}

// sessionUI serializes terminal output and stdin prompts between the
// parent run and per-child watcher goroutines.
type sessionUI struct {
	be Backend
	mu sync.Mutex
	wg sync.WaitGroup
	// json mode: raw events on stdout, prompts on stderr.
	json   bool
	enc    *json.Encoder
	out    io.Writer
	status map[string]string
	// sawText marks run IDs whose text was already streamed this
	// session, so run.finished doesn't print the result twice.
	sawText map[string]bool
}

// session watches a run to completion, streaming output and handling
// approval / reconcile prompts. Sub-agent runs announced by
// child.started are followed in parallel goroutines with [sub:] prefixes.
func session(ctx context.Context, be Backend, runID string, jsonOut bool) {
	watchSignals()
	setCurrent(be, runID)
	defer clearCurrent()

	wctx, wcancel := context.WithCancel(ctx)
	defer wcancel()
	s := &sessionUI{be: be, sawText: map[string]bool{}, json: jsonOut}
	if jsonOut {
		s.enc = json.NewEncoder(os.Stdout)
		s.out = os.Stderr // approval prompts must not corrupt the JSON stream
		s.status = map[string]string{}
	} else {
		s.out = os.Stdout
	}
	defer func() {
		wcancel()
		s.wg.Wait()
	}()
	ch, err := be.Watch(wctx, runID, 0)
	if err != nil {
		fatal(err)
	}
	for ev := range ch {
		s.handleEvent(wctx, runID, ev, "")
		if ev.Type == schema.EventRunFinished {
			if jsonOut && s.status[runID] != string(store.RunSucceeded) {
				os.Exit(1) // failed/cancelled run: a real exit code for CI
			}
			return
		}
	}
}

// watchChild follows a sub-agent run, rendering tool summaries and its
// final status under a [sub:description] prefix. Child text is not
// echoed (only the tool call summaries and the outcome).
func (s *sessionUI) watchChild(ctx context.Context, runID, desc string) {
	defer s.wg.Done()
	prefix := "[sub:" + desc + "] "
	ch, err := s.be.Watch(ctx, runID, 0)
	if err != nil {
		s.mu.Lock()
		fmt.Printf("%swatch failed: %v\n", prefix, err)
		s.mu.Unlock()
		return
	}
	for ev := range ch {
		s.handleEvent(ctx, runID, ev, prefix)
		if ev.Type == schema.EventRunFinished {
			return
		}
	}
}

// handleEvent renders one event to the terminal and answers prompts.
// prefix is "" for the watched run and "[sub:desc] " for a child run —
// child events only show tool-call summaries and the final status.
func (s *sessionUI) handleEvent(ctx context.Context, runID string, ev schema.Event, prefix string) {
	if s.json {
		s.handleEventJSON(ctx, runID, ev, prefix)
		return
	}
	switch ev.Type {
	case schema.EventMessageDelta:
		if prefix != "" {
			return
		}
		var se model.StreamEvent
		if json.Unmarshal(ev.Data, &se) == nil && se.Type == model.EventTextDelta {
			s.mu.Lock()
			s.sawText[runID] = true
			fmt.Print(se.Delta)
			s.mu.Unlock()
		}
	case schema.EventMessageCompleted:
		if prefix == "" {
			s.mu.Lock()
			fmt.Println()
			s.mu.Unlock()
		}
	case schema.EventChildStarted:
		var d childStartedEvent
		if json.Unmarshal(ev.Data, &d) == nil && d.ChildRunID != "" {
			s.mu.Lock()
			fmt.Printf("\n%s %s (%s)\n", "[sub:"+d.Description+"] spawned", d.ChildRunID, d.Agent)
			s.mu.Unlock()
			s.wg.Add(1)
			go s.watchChild(ctx, d.ChildRunID, d.Description)
		}
	case schema.EventToolProposed:
		var d struct {
			CallID string `json:"call_id"`
		}
		json.Unmarshal(ev.Data, &d)
		s.mu.Lock()
		fmt.Printf("%s> %s\n", prefix, callSummary(s.be, runID, d.CallID))
		s.mu.Unlock()
	case schema.EventToolCompleted:
		var d struct {
			CallID  string `json:"call_id"`
			IsError bool   `json:"is_error"`
		}
		json.Unmarshal(ev.Data, &d)
		s.mu.Lock()
		fmt.Printf("%s  %s\n", prefix, resultSummary(s.be, runID, d.CallID, d.IsError))
		s.mu.Unlock()
	case schema.EventRunStateChanged:
		var d struct {
			To         string `json:"to"`
			WaitReason string `json:"wait_reason"`
		}
		if json.Unmarshal(ev.Data, &d) == nil && d.To == store.RunWaiting {
			// mu serializes stdin: parent and child prompts interleave
			// cleanly, one prompt at a time.
			s.mu.Lock()
			switch d.WaitReason {
			case store.WaitApproval:
				s.promptApprovals(runID, prefix)
			case store.WaitInput:
				s.promptGraphInput(runID, prefix)
			default:
				s.promptReconcile(runID, prefix)
			}
			s.mu.Unlock()
		}
	case schema.EventGraphInterrupted:
		var d struct {
			Node   string `json:"node"`
			Prompt string `json:"prompt"`
		}
		if json.Unmarshal(ev.Data, &d) == nil {
			s.mu.Lock()
			fmt.Printf("%s[graph] node %s waits for input", prefix, d.Node)
			if d.Prompt != "" {
				fmt.Printf(": %s", d.Prompt)
			}
			fmt.Println()
			s.mu.Unlock()
		}
	case schema.EventRunFinished:
		var d struct {
			Status string `json:"status"`
			Result string `json:"result"`
			Error  *struct {
				Code    schema.Code `json:"code"`
				Message string      `json:"message"`
			} `json:"error"`
		}
		if json.Unmarshal(ev.Data, &d) == nil {
			s.mu.Lock()
			switch {
			case prefix != "":
				fmt.Printf("%s[%s]\n", prefix, d.Status)
			case d.Error != nil:
				// A budget wrap-up summary rides on failed runs; show it
				// when it was not already streamed this session.
				if d.Result != "" && !s.sawText[runID] {
					fmt.Printf("\n%s\n", d.Result)
				}
				fmt.Printf("\n[%s] %s: %s\n", d.Status, d.Error.Code, d.Error.Message)
			case s.sawText[runID]:
				// The result was already streamed as text deltas —
				// print only the status line.
				fmt.Printf("\n[%s]\n", d.Status)
			default:
				// No deltas this session (resume / replay): print the
				// stored result once.
				fmt.Printf("\n[%s] %s\n", d.Status, d.Result)
			}
			s.mu.Unlock()
		}
	}
}

// childStartedEvent mirrors the runtime's child.started payload.
type childStartedEvent struct {
	ChildRunID  string `json:"child_run_id"`
	Description string `json:"description"`
	Agent       string `json:"agent"`
}

// callSummary renders "> name: <args>" for a proposed call.
func callSummary(be Backend, runID, callID string) string {
	v, err := be.Get(context.Background(), runID)
	if err != nil {
		return callID
	}
	for _, c := range v.Calls {
		if c.CallID == callID {
			return c.Name + ": " + clip.Ellipsis(string(c.Input), 120)
		}
	}
	return callID
}

// resultSummary renders a call's result, truncated.
func resultSummary(be Backend, runID, callID string, isErr bool) string {
	v, err := be.Get(context.Background(), runID)
	if err != nil {
		return "(done)"
	}
	for _, c := range v.Calls {
		if c.CallID != callID || c.Result == nil {
			continue
		}
		var sb strings.Builder
		for _, b := range c.Result.Content {
			sb.WriteString(b.Text)
		}
		s := strings.TrimSpace(sb.String())
		if isErr {
			return "✗ " + clip.Ellipsis(s, 300)
		}
		return clip.Ellipsis(s, 300)
	}
	return "(done)"
}

// promptApprovals asks the user to approve each still-pending call.
// Call with s.mu held so parent and child prompts never interleave.
func (s *sessionUI) promptApprovals(runID, prefix string) {
	v, err := s.be.Get(context.Background(), runID)
	if err != nil || len(v.Pending) == 0 {
		return
	}
	for _, ap := range v.Pending {
		summary := ap.CallID
		for _, c := range v.Calls {
			if c.CallID == ap.CallID {
				summary = c.Name + " " + clip.Ellipsis(string(c.Input), 80)
			}
		}
		fmt.Fprintf(s.out, "%sApprove %s? [y/N] ", prefix, summary)
		line, _ := stdin.ReadString('\n')
		ok := strings.HasPrefix(strings.ToLower(strings.TrimSpace(line)), "y")
		if err := s.be.Decide(context.Background(), engine.Decision{
			CallID: ap.CallID, Approve: ok, Actor: "cli"}); err != nil {
			fmt.Fprintln(s.out, "decide:", err)
		}
	}
}

// promptGraphInput asks the user for a graph interrupt node's input.
// Call with s.mu held so prompts never interleave.
func (s *sessionUI) promptGraphInput(runID, prefix string) {
	v, err := s.be.Get(context.Background(), runID)
	if err != nil || v.Graph == nil {
		return
	}
	for _, st := range v.Graph.Steps {
		if st.Status != store.GraphStepWaiting {
			continue
		}
		fmt.Fprintf(s.out, "%s[graph] input for node %s: ", prefix, st.Node)
		line, _ := stdin.ReadString('\n')
		value, _ := json.Marshal(strings.TrimSpace(line))
		if err := s.be.ProvideInput(context.Background(), runID,
			st.Node, value); err != nil {
			fmt.Fprintln(s.out, "graph input:", err)
		}
	}
}

// promptReconcile offers the five resolution actions for unknown calls.
// Call with s.mu held so parent and child prompts never interleave.
func (s *sessionUI) promptReconcile(runID, prefix string) {
	v, err := s.be.Get(context.Background(), runID)
	if err != nil {
		return
	}
	for _, c := range v.Calls {
		if c.Status != store.CallUnknown {
			continue
		}
		fmt.Fprintf(s.out, "%scall %s (%s) outcome unknown — "+
			"[q]requery/[a]pplied/[n]ot-applied/[r]etry-risk/[x]abandon? ",
			prefix, c.CallID, c.Name)
		line, _ := stdin.ReadString('\n')
		action := map[string]string{
			"q": engine.ResolveRequery,
			"a": engine.ResolveConfirmApplied,
			"n": engine.ResolveConfirmNotApplied,
			"r": engine.ResolveAuthorizeRetry,
			"x": engine.ResolveAbandon,
		}[strings.ToLower(strings.TrimSpace(line))]
		if action == "" {
			action = engine.ResolveAbandon
		}
		res := engine.Resolution{CallID: c.CallID, Action: action}
		switch action {
		case engine.ResolveConfirmApplied, engine.ResolveConfirmNotApplied:
			fmt.Printf("%sdeclaration (required): ", prefix)
			n, _ := stdin.ReadString('\n')
			res.Note = strings.TrimSpace(n)
		case engine.ResolveAuthorizeRetry:
			fmt.Printf("%sacknowledge duplicate-effect risk? [y/N] ", prefix)
			n, _ := stdin.ReadString('\n')
			res.RiskAcknowledged = strings.EqualFold(
				strings.TrimSpace(n), "y")
		}
		if _, err := s.be.ResolveOperation(context.Background(), res); err != nil {
			fmt.Println("resolve:", err)
		}
	}
}

// repl reads one prompt per line; each line submits a run on the same task.
func repl(ctx context.Context, be Backend, def agent.Definition) {
	fmt.Println("repl — one line = one run, empty line to quit")
	var taskID string
	for {
		line, err := stdin.ReadString('\n')
		line = strings.TrimSpace(line)
		if errors.Is(err, io.EOF) || line == "" {
			return
		}
		ref, err := be.Submit(ctx, engine.SubmitRequest{
			TaskID: taskID, Definition: def, Input: engine.TextInput(line)})
		if err != nil {
			fmt.Println("submit:", err)
			continue
		}
		taskID = ref.TaskID
		session(ctx, be, ref.RunID, false)
	}
}

// runsLs prints the newest runs.
func runsLs(ctx context.Context, be Backend) {
	runs, err := be.ListRuns(ctx, 20)
	if err != nil {
		fatal(err)
	}
	fmt.Printf("%-14s %-10s %-8s %s\n", "run_id", "status", "turns", "result")
	for _, r := range runs {
		fmt.Printf("%-14s %-10s %-8d %s\n", r.ID, r.Status, r.Turn, clip.Ellipsis(r.Result, 60))
	}
}

// runsShow dumps one run's view as JSON.
func runsShow(ctx context.Context, be Backend, runID string) {
	v, err := be.Get(ctx, runID)
	if err != nil {
		fatal(err)
	}
	b, _ := json.MarshalIndent(v, "", "  ")
	fmt.Println(string(b))
}

// handleEventJSON emits each event as one JSON line (streaming-json like
// `claude -p --output-format stream-json`) while still driving approval,
// graph-input and reconcile prompts on stderr.
func (s *sessionUI) handleEventJSON(ctx context.Context, runID string, ev schema.Event, prefix string) {
	s.mu.Lock()
	_ = s.enc.Encode(ev)
	s.mu.Unlock()
	switch ev.Type {
	case schema.EventChildStarted:
		var d childStartedEvent
		if json.Unmarshal(ev.Data, &d) == nil && d.ChildRunID != "" {
			s.wg.Add(1)
			go s.watchChild(ctx, d.ChildRunID, d.Description)
		}
	case schema.EventRunStateChanged:
		var d struct {
			To         string `json:"to"`
			WaitReason string `json:"wait_reason"`
		}
		if json.Unmarshal(ev.Data, &d) == nil && d.To == store.RunWaiting {
			s.mu.Lock()
			switch d.WaitReason {
			case store.WaitApproval:
				s.promptApprovals(runID, prefix)
			case store.WaitInput:
				s.promptGraphInput(runID, prefix)
			default:
				s.promptReconcile(runID, prefix)
			}
			s.mu.Unlock()
		}
	case schema.EventRunFinished:
		var d struct {
			Status string `json:"status"`
		}
		if json.Unmarshal(ev.Data, &d) == nil {
			s.mu.Lock()
			s.status[runID] = d.Status
			s.mu.Unlock()
		}
	}
}
