package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/evals"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/integrations/model/provider"
	"github.com/threads3/threads3/internal/configdir"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	code "github.com/threads3/threads3/x/code"
	"github.com/threads3/threads3/x/code/tui"
	"github.com/threads3/threads3/x/serve"
)

const defaultDevAddr = "127.0.0.1:7733"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return 2
	}
	var err error
	switch args[0] {
	case "code":
		err = runCode(ctx, args[1:], os.Stdin, stdout)
	case "trust":
		err = runTrust(ctx, args[1:], stdout)
	case "dev":
		err = runDev(ctx, args[1:], stdout)
	case "sdk":
		err = runSDK(ctx, args[1:])
	case "logs":
		err = runLogs(ctx, args[1:], stdout)
	case "tree":
		err = runTree(ctx, args[1:], stdout)
	case "fork":
		err = runFork(ctx, args[1:], stdout)
	case "evals":
		err = runEvals(ctx, args[1:], stdout)
	case "improve":
		err = runImprove(ctx, args[1:], stdout)
	case "train":
		err = runTrain(ctx, args[1:], stdout)
	case "audit":
		err = runAudit(ctx, args[1:], stdout)
	case "help", "-h", "--help":
		usage(stdout)
		return 0
	default:
		fmt.Fprintf(stderr, "unknown command %q\n", args[0])
		usage(stderr)
		return 2
	}
	if err != nil {
		fmt.Fprintln(stderr, "threads3:", err)
		return 1
	}
	return 0
}

func usage(w io.Writer) {
	fmt.Fprintln(w, `Usage:
  threads3 code [--workdir DIR] [--model SPEC] [--approve-mode plan|ask|auto|yolo] [--continue] [--resume]
  threads3 code -p PROMPT [--output text|json] [same options]
  threads3 trust [--workdir DIR]
  threads3 dev [--store DIR] [--addr 127.0.0.1:7733] [--allow-write] [--watch]
  threads3 sdk [--store DIR] [--model SPEC] [--instructions TEXT] [--fake-script FILE]
  threads3 logs [--server URL] [--token TOKEN] [--limit N] THREAD
  threads3 tree [--server URL] [--token TOKEN] THREAD
  threads3 fork [--server URL] [--token TOKEN] THREAD ENTRY [NEW-ID]
  threads3 evals capture [--server URL] [--token TOKEN] [--entry ID] THREAD OUTPUT.jsonl
  threads3 evals ci [--config .threads3/evals.yaml] [--junit FILE] [--markdown FILE]
  threads3 improve --agent NAME [--store DIR] [--assets DIR] [--dataset FILE --target CMD] [--publish]
  threads3 improve rollback [--assets DIR] --kind KIND --name NAME [--label prod]
  threads3 train --agent NAME [--iterations N] [--feedback TEXT] [same evaluation options]
  threads3 audit verify [--store DIR] [--pubkey BASE64|FILE] THREAD
  threads3 audit export [--store DIR] THREAD OUTPUT.jsonl
  threads3 audit checkpoint [--store DIR] --key BASE64|FILE [--key-id ID] THREAD

The dev server exposes the embedded UI at /v1/dev/ and the read-only /v1/dev API by default; it only binds loopback.`)
}

func runAudit(ctx context.Context, args []string, stdout io.Writer) error {
	if len(args) == 0 {
		return errors.New("audit requires verify, export or checkpoint")
	}
	cmd, rest := args[0], args[1:]
	fs := flag.NewFlagSet("audit "+cmd, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	storeDir := fs.String("store", "", "JSONL thread store directory")
	pubkeyFlag := fs.String("pubkey", "", "base64 ed25519 public key or key file")
	keyFlag := fs.String("key", "", "base64 ed25519 seed/private key or key file")
	keyID := fs.String("key-id", "", "checkpoint key identifier")
	if err := fs.Parse(rest); err != nil {
		return err
	}
	if *storeDir == "" {
		base := configdir.Dir()
		if base == "" {
			return errors.New("cannot resolve config directory; pass --store")
		}
		*storeDir = filepath.Join(base, "devlogs")
	}
	store := log.NewJSONL(*storeDir)
	switch cmd {
	case "verify":
		if fs.NArg() != 1 {
			return errors.New("audit verify requires THREAD")
		}
		h, err := store.Open(ctx, fs.Arg(0), log.ReadOnly)
		if err != nil {
			return err
		}
		defer h.Close()
		entries, err := log.All(ctx, h)
		if err != nil {
			return err
		}
		if err := log.VerifyChain(entries); err != nil {
			return err
		}
		checkpoints := 0
		if *pubkeyFlag != "" {
			pub, err := readEd25519Key(*pubkeyFlag, false)
			if err != nil {
				return err
			}
			for _, e := range entries {
				if !log.AuditCheckpoint.Is(e) {
					continue
				}
				data, err := log.AuditCheckpoint.Decode(e)
				if err != nil {
					return err
				}
				if data.Thread != fs.Arg(0) {
					continue
				}
				if err := log.VerifyCheckpoint(pub, e, entries, fs.Arg(0)); err != nil {
					return err
				}
				checkpoints++
			}
			if checkpoints == 0 {
				return errors.New("no audit checkpoints found for thread")
			}
		}
		fmt.Fprintf(stdout, "audit chain ok: %d entries", len(entries))
		if *pubkeyFlag != "" {
			fmt.Fprintf(stdout, ", %d checkpoints verified", checkpoints)
		} else {
			fmt.Fprint(stdout, " (checkpoint signatures not verified: no --pubkey)")
		}
		fmt.Fprintln(stdout)
		return nil
	case "export":
		if fs.NArg() != 2 {
			return errors.New("audit export requires THREAD OUTPUT.jsonl")
		}
		h, err := store.Open(ctx, fs.Arg(0), log.ReadOnly)
		if err != nil {
			return err
		}
		defer h.Close()
		entries, err := log.All(ctx, h)
		if err != nil {
			return err
		}
		raw, err := log.ExportChain(entries)
		if err != nil {
			return err
		}
		return writePrivateFile(fs.Arg(1), raw)
	case "checkpoint":
		if fs.NArg() != 1 {
			return errors.New("audit checkpoint requires THREAD")
		}
		if *keyFlag == "" {
			return errors.New("audit checkpoint requires --key")
		}
		private, err := readEd25519Key(*keyFlag, true)
		if err != nil {
			return err
		}
		h, err := store.Open(ctx, fs.Arg(0), log.ReadWrite)
		if err != nil {
			return err
		}
		defer h.Close()
		entries, err := log.All(ctx, h)
		if err != nil {
			return err
		}
		checkpoint, err := log.SignCheckpoint(private, *keyID, fs.Arg(0), entries)
		if err != nil {
			return err
		}
		stored, err := h.Append(ctx, checkpoint)
		if err != nil {
			return err
		}
		if err := h.Flush(ctx); err != nil {
			return err
		}
		fmt.Fprintf(stdout, "checkpoint %s appended\n", stored[0].ID)
		return nil
	default:
		return fmt.Errorf("unknown audit command %q", cmd)
	}
}

func writePrivateFile(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Truncate(0); err != nil {
		_ = f.Close()
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func readEd25519Key(value string, private bool) ([]byte, error) {
	if value == "" {
		return nil, errors.New("empty key")
	}
	if st, err := os.Stat(value); err == nil && !st.IsDir() {
		data, err := os.ReadFile(value)
		if err != nil {
			return nil, err
		}
		value = strings.TrimSpace(string(data))
	}
	raw, err := base64.StdEncoding.DecodeString(value)
	if err != nil {
		return nil, fmt.Errorf("key is not base64: %w", err)
	}
	if private {
		switch len(raw) {
		case ed25519.SeedSize:
			return ed25519.NewKeyFromSeed(raw), nil
		case ed25519.PrivateKeySize:
			return append([]byte(nil), raw...), nil
		default:
			return nil, fmt.Errorf("private key has %d bytes, want seed %d or key %d", len(raw), ed25519.SeedSize, ed25519.PrivateKeySize)
		}
	}
	if len(raw) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("public key has %d bytes, want %d", len(raw), ed25519.PublicKeySize)
	}
	return append([]byte(nil), raw...), nil
}

func runCode(ctx context.Context, args []string, stdin io.Reader, stdout io.Writer) error {
	fs := flag.NewFlagSet("code", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	workdir := fs.String("workdir", "", "workspace directory")
	modelSpec := fs.String("model", "", "provider:model spec")
	modeFlag := fs.String("approve-mode", string(code.ModeAsk), "approval mode")
	cont := fs.Bool("continue", false, "continue the latest session of this project")
	resume := fs.Bool("resume", false, "select a session of this project")
	prompt := fs.String("p", "", "run one prompt non-interactively")
	output := fs.String("output", "text", "headless output format: text or json")
	if err := fs.Parse(args); err != nil {
		return err
	}
	promptSet := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "p" {
			promptSet = true
		}
	})
	if promptSet && strings.TrimSpace(*prompt) == "" {
		return errors.New("-p requires a non-empty prompt")
	}
	if fs.NArg() != 0 {
		return errors.New("code accepts no positional arguments")
	}
	if promptSet && *resume {
		return errors.New("--resume is interactive and cannot be used with -p")
	}
	if *output != "text" && *output != "json" {
		return fmt.Errorf("unknown output format %q (want text or json)", *output)
	}
	if *workdir == "" {
		wd, err := os.Getwd()
		if err != nil {
			return err
		}
		*workdir = wd
	}
	mode := code.ApprovalMode(strings.ToLower(*modeFlag))
	cfg := code.Config{Workdir: *workdir, ApprovalMode: mode}
	env, err := code.Prepare(cfg)
	if err != nil {
		return err
	}
	prof, err := code.LoadProfile(env)
	if err != nil {
		return err
	}
	if prof != nil {
		defer prof.Close()
		cfg.Extensions = prof.Host
	}
	thread := ""
	if *cont {
		thread, err = env.LatestSession(ctx)
		if err != nil {
			return err
		}
	} else if *resume {
		infos, err := env.Sessions(ctx)
		if err != nil {
			return err
		}
		if len(infos) == 0 {
			return errors.New("no sessions for this project")
		}
		for i, info := range infos {
			fmt.Fprintf(stdout, "%d) %s\n", i+1, info.Header.ID)
		}
		fmt.Fprint(stdout, "session number: ")
		var n int
		if _, err := fmt.Fscan(stdin, &n); err != nil || n < 1 || n > len(infos) {
			return errors.New("invalid session selection")
		}
		thread = infos[n-1].Header.ID
	}
	var current modelCloser
	currentSpec, currentMode := *modelSpec, mode
	openAgent := func(spec string, mode code.ApprovalMode) (*code.Agent, error) {
		m, err := provider.Open(spec)
		if err != nil {
			return nil, err
		}
		cfg := cfg
		cfg.ApprovalMode = mode
		agentEnv, err := code.Prepare(cfg)
		if err != nil {
			return nil, err
		}
		a, err := code.NewWithEnvironment(m, agentEnv, cfg)
		if err != nil {
			return nil, err
		}
		if current != nil {
			_ = current.Close()
		}
		current = a
		currentSpec, currentMode = spec, mode
		return a, nil
	}
	a, err := openAgent(*modelSpec, mode)
	if err != nil {
		return err
	}
	// The receiver of a deferred method call is evaluated immediately. Evaluate
	// current when runCode returns instead: /model and /approve-mode replace the
	// agent, and the replacement owns the final set of background processes.
	defer func() { _ = current.Close() }()
	if promptSet {
		return runHeadlessCode(ctx, a, thread, env.Workdir, *prompt, *output, stdout)
	}
	if *output != "text" {
		return errors.New("--output requires -p")
	}
	return tui.Run(ctx, tui.Config{
		Agent: a, Workdir: env.Workdir, Thread: thread, ApprovalMode: mode, Model: *modelSpec,
		SetApprovalMode: func(mode code.ApprovalMode) (*code.Agent, error) { return openAgent(currentSpec, mode) },
		SetModel:        func(spec string) (*code.Agent, error) { return openAgent(spec, currentMode) },
		Commands:        extensionCommands(prof),
	})
}

func extensionCommands(prof *code.Profile) map[string]func(string) string {
	out := map[string]func(string) string{}
	if prof == nil || prof.Host == nil {
		return out
	}
	for _, cmd := range prof.Host.Commands() {
		cmd := cmd
		if builtinCodeCommand(cmd.Name) {
			continue
		}
		out[strings.ToLower(cmd.Name)] = func(args string) string {
			text, err := cmd.Run(context.Background(), args)
			if err != nil {
				return "error: " + err.Error()
			}
			return text
		}
	}
	return out
}

func builtinCodeCommand(name string) bool {
	switch name {
	case "help", "cost", "approve-mode", "model", "compact", "tree", "fork", "undo":
		return true
	default:
		return false
	}
}

type headlessResult struct {
	Thread  string            `json:"thread"`
	Status  string            `json:"status"`
	Text    string            `json:"text"`
	Usage   *schema.Usage     `json:"usage,omitempty"`
	Pending []durable.Pending `json:"pending,omitempty"`
	Output  json.RawMessage   `json:"output,omitempty"`
}

func runHeadlessCode(ctx context.Context, a *code.Agent, thread, workdir, prompt, output string, stdout io.Writer) error {
	if output != "text" && output != "json" {
		return fmt.Errorf("unknown output format %q (want text or json)", output)
	}
	withoutImages, images, err := code.ExpandMediaRefs(workdir, prompt)
	if err != nil {
		return err
	}
	expanded, err := code.ExpandFileRefs(workdir, withoutImages)
	if err != nil {
		return err
	}
	msg := schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: expanded}}}
	msg.Content = append(msg.Content, images...)
	res, err := a.Invoke(ctx, thread, deep.UserMessages(msg))
	if err != nil {
		return err
	}
	if output == "text" {
		if text := res.Text(); text != "" {
			if _, err := fmt.Fprintln(stdout, text); err != nil {
				return err
			}
		}
		if string(res.Status) != "ready" {
			_, err := fmt.Fprintf(stdout, "status: %s (%d pending; use --output json for details)\n", res.Status, len(res.Pending))
			return err
		}
		return nil
	}
	enc := json.NewEncoder(stdout)
	enc.SetEscapeHTML(false)
	return enc.Encode(headlessResult{Thread: res.Thread, Status: string(res.Status), Text: res.Text(), Usage: res.Usage, Pending: res.Pending, Output: res.Output})
}

func runTrust(_ context.Context, args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("trust", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	workdir := fs.String("workdir", "", "workspace directory")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("trust accepts no positional arguments")
	}
	if *workdir == "" {
		wd, err := os.Getwd()
		if err != nil {
			return err
		}
		*workdir = wd
	}
	abs, err := filepath.Abs(*workdir)
	if err != nil {
		return err
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		abs = resolved
	}
	conf := configdir.Dir()
	if conf == "" {
		return errors.New("cannot resolve threads3 config directory")
	}
	root := code.ProjectRoot(abs)
	digest, err := code.TrustProjectProfile(conf, root)
	if err != nil {
		return err
	}
	fmt.Fprintf(stdout, "trusted %s (%s)\n", filepath.Join(root, ".threads3", "profile.yaml"), digest)
	return nil
}

type modelCloser interface{ Close() error }

type fakeScriptStep struct {
	Message *schema.Message `json:"message"`
}

func openFakeScript(path string) (model.Model, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var steps []fakeScriptStep
	if err := json.Unmarshal(raw, &steps); err != nil {
		return nil, fmt.Errorf("fake script: %w", err)
	}
	out := make([]fake.Step, 0, len(steps))
	for i, step := range steps {
		if step.Message == nil {
			return nil, fmt.Errorf("fake script step %d has no message", i)
		}
		out = append(out, fake.Step{Message: step.Message})
	}
	return fake.New(fake.Config{Capabilities: model.Capabilities{Tools: true}, Steps: out}), nil
}

func runSDK(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("sdk", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	storeDir := fs.String("store", "", "JSONL thread store directory")
	modelSpec := fs.String("model", "", "default provider:model spec")
	instructions := fs.String("instructions", "", "default SDK agent instructions")
	fakeScript := fs.String("fake-script", "", "offline scripted model JSON for SDK contract tests")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("sdk accepts no positional arguments")
	}
	if *storeDir == "" {
		base := configdir.Dir()
		if base == "" {
			return errors.New("cannot resolve config directory; pass --store")
		}
		*storeDir = filepath.Join(base, "sdklogs")
	}
	if err := os.MkdirAll(*storeDir, 0o700); err != nil {
		return err
	}
	s, err := serve.New(serve.Config{
		Agents:   serve.NewRegistry(),
		Store:    log.NewJSONL(*storeDir),
		Workers:  1,
		Surfaces: []serve.Surface{serve.SurfaceJSONRPC},
		SDK: serve.SDKConfig{
			Instructions: *instructions,
			OpenModel: func(ctx context.Context, spec string) (model.Model, error) {
				if *fakeScript != "" {
					return openFakeScript(*fakeScript)
				}
				if spec == "" {
					spec = *modelSpec
				}
				return provider.Open(spec)
			},
		},
	})
	if err != nil {
		return err
	}
	defer s.Close()
	return s.ServeStdio(ctx, os.Stdin, os.Stdout)
}

func runDev(ctx context.Context, args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("dev", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	storeDir := fs.String("store", "", "JSONL thread store directory")
	addr := fs.String("addr", defaultDevAddr, "loopback listen address")
	allowWrite := fs.Bool("allow-write", false, "allow fork/resume writes through /v1/dev")
	watch := fs.Bool("watch", false, "restart the dev server when Go/devui sources change")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("dev accepts no positional arguments")
	}
	if *watch {
		return runDevWatch(ctx, args, stdout)
	}
	if *storeDir == "" {
		base := configdir.Dir()
		if base == "" {
			return errors.New("cannot resolve config directory; pass --store")
		}
		*storeDir = filepath.Join(base, "devlogs")
	}
	host, port, err := net.SplitHostPort(*addr)
	if err != nil {
		return fmt.Errorf("invalid addr: %w", err)
	}
	if !loopbackHost(host) {
		return errors.New("dev only binds loopback addresses")
	}
	if port == "" {
		return errors.New("addr needs a port")
	}
	if err := os.MkdirAll(*storeDir, 0o700); err != nil {
		return err
	}
	s, err := serve.New(serve.Config{
		Agents:   serve.NewRegistry(),
		Store:    log.NewJSONL(*storeDir),
		Workers:  1,
		Surfaces: []serve.Surface{serve.SurfaceDev},
		DevWrite: *allowWrite,
	})
	if err != nil {
		return err
	}
	defer s.Close()
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	hs := &http.Server{Handler: loopbackHostOnly(s.Handler()), ReadHeaderTimeout: 5 * time.Second}
	shutdownDone := make(chan struct{})
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = hs.Shutdown(shutdown)
		close(shutdownDone)
	}()
	fmt.Fprintf(stdout, "threads3 dev UI at http://%s/v1/dev/ (store %s)\n", ln.Addr().String(), *storeDir)
	err = hs.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		if ctx.Err() != nil {
			<-shutdownDone
		}
		return nil
	}
	return err
}

func withoutWatchArgs(args []string) []string {
	out := make([]string, 0, len(args))
	for _, a := range args {
		if a == "--watch" || a == "-watch" || strings.HasPrefix(a, "--watch=") || strings.HasPrefix(a, "-watch=") {
			continue
		}
		out = append(out, a)
	}
	return out
}

func moduleRoot(dir string) string {
	for {
		if st, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil && !st.IsDir() {
			return dir
		}
		up := filepath.Dir(dir)
		if up == dir {
			return ""
		}
		dir = up
	}
}

func watchFingerprint(root string) (string, error) {
	h := sha256.New()
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", "node_modules":
				return filepath.SkipDir
			}
			return nil
		}
		name := d.Name()
		watch := strings.HasSuffix(name, ".go") || strings.HasSuffix(name, ".jsx") || strings.HasSuffix(name, ".css") || strings.HasSuffix(name, ".html") || name == "package.json"
		if !watch {
			return nil
		}
		st, err := d.Info()
		if err != nil {
			return err
		}
		fmt.Fprintf(h, "%s:%d:%d\n", path, st.Size(), st.ModTime().UnixNano())
		return nil
	})
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func runDevWatch(ctx context.Context, args []string, stdout io.Writer) error {
	cwd, err := os.Getwd()
	if err != nil {
		return err
	}
	root := moduleRoot(cwd)
	if root == "" {
		return errors.New("--watch requires running inside the threads3 source module")
	}
	prefix := fmt.Sprintf("threads3-dev-watch-%d-", os.Getpid())
	var bins []string
	defer func() {
		for _, bin := range bins {
			_ = os.Remove(bin)
		}
	}()
	childArgs := append([]string{"dev"}, withoutWatchArgs(args)...)
	fmt.Fprintln(stdout, "threads3 dev watch: restarting on source changes")
	var child *exec.Cmd
	var childDone chan struct{}
	build := func() (string, error) {
		bin := filepath.Join(os.TempDir(), prefix+strconv.Itoa(len(bins)))
		if runtime.GOOS == "windows" {
			bin += ".exe"
		}
		uiDir := filepath.Join(root, "x", "serve", "devui-src")
		if st, err := os.Stat(filepath.Join(uiDir, "package.json")); err == nil && !st.IsDir() {
			if st, err := os.Stat(filepath.Join(uiDir, "node_modules")); err != nil || !st.IsDir() {
				npmCI := exec.CommandContext(ctx, "npm", "ci", "--ignore-scripts")
				npmCI.Dir = uiDir
				if out, err := npmCI.CombinedOutput(); err != nil {
					return "", fmt.Errorf("npm ci: %w: %s", err, strings.TrimSpace(string(out)))
				}
			}
			npmBuild := exec.CommandContext(ctx, "npm", "run", "build", "--silent")
			npmBuild.Dir = uiDir
			if out, err := npmBuild.CombinedOutput(); err != nil {
				return "", fmt.Errorf("devui build: %w: %s", err, strings.TrimSpace(string(out)))
			}
		}
		c := exec.CommandContext(ctx, "go", "build", "-o", bin, "./cmd/threads3")
		c.Dir = root
		if out, err := c.CombinedOutput(); err != nil {
			return "", fmt.Errorf("go build: %w: %s", err, strings.TrimSpace(string(out)))
		}
		bins = append(bins, bin)
		return bin, nil
	}
	stop := func() {
		if child != nil && child.Process != nil {
			_ = child.Process.Kill()
			if childDone != nil {
				select {
				case <-childDone:
				case <-time.After(2 * time.Second):
				}
			}
		}
	}
	start := func() error {
		bin, err := build()
		if err != nil {
			return err
		}
		c := exec.CommandContext(ctx, bin, childArgs...)
		c.Dir = cwd
		c.Stdout = stdout
		c.Stderr = stdout
		if err := c.Start(); err != nil {
			return err
		}
		child = c
		childDone = make(chan struct{})
		go func(done chan struct{}) {
			_ = c.Wait()
			close(done)
		}(childDone)
		return nil
	}
	if err := start(); err != nil {
		return err
	}
	defer stop()
	fp, err := watchFingerprint(root)
	if err != nil {
		return err
	}
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-childDone:
			return errors.New("dev server exited")
		case <-t.C:
			next, err := watchFingerprint(root)
			if err != nil {
				return err
			}
			if next == fp {
				continue
			}
			fp = next
			bin, err := build()
			if err != nil {
				fmt.Fprintf(stdout, "threads3 dev watch: rebuild failed: %v\n", err)
				continue
			}
			fp, err = watchFingerprint(root)
			if err != nil {
				return err
			}
			fmt.Fprintln(stdout, "threads3 dev watch: source changed, restarting")
			stop()
			c := exec.CommandContext(ctx, bin, childArgs...)
			c.Dir = cwd
			c.Stdout = stdout
			c.Stderr = stdout
			if err := c.Start(); err != nil {
				return err
			}
			child = c
			childDone = make(chan struct{})
			go func(done chan struct{}) {
				_ = c.Wait()
				close(done)
			}(childDone)
		}
	}
}

func loopbackHostOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !loopbackRequestHost(r.Host) {
			http.Error(w, "dev API only accepts loopback hostnames", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func loopbackRequestHost(hostport string) bool {
	host := hostport
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		host = h
	}
	host = strings.TrimSuffix(host, ".")
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = strings.TrimPrefix(strings.TrimSuffix(host, "]"), "[")
	}
	return host != "" && loopbackHost(host)
}

func loopbackHost(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func runEvals(ctx context.Context, args []string, stdout io.Writer) error {
	if len(args) == 0 {
		return errors.New("evals needs capture or ci")
	}
	switch args[0] {
	case "capture":
		return runEvalsCapture(ctx, args[1:], stdout)
	case "ci":
		return runEvalsCI(ctx, args[1:], stdout)
	default:
		return fmt.Errorf("unknown evals command %q", args[0])
	}
}

func runEvalsCapture(ctx context.Context, args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("evals capture", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	server := serverFlag(fs)
	token := tokenFlag(fs)
	entryID := fs.String("entry", "", "capture through this entry id")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 2 {
		return errors.New("evals capture needs THREAD OUTPUT.jsonl")
	}
	client, err := newClient(*server, *token)
	if err != nil {
		return err
	}
	tree, err := getTree(ctx, client, fs.Arg(0))
	if err != nil {
		return err
	}
	var msgs []schema.Message
	entryFound := *entryID == ""
	entryActive := *entryID == ""
	for _, e := range tree.Entries {
		if e.ID == *entryID {
			entryFound = true
			entryActive = e.Active
		}
		if !e.Active {
			continue
		}
		if e.Type == log.Message.Name() {
			var msg schema.Message
			if json.Unmarshal(e.Data, &msg) == nil {
				msgs = append(msgs, msg)
			}
		}
		if *entryID != "" && e.ID == *entryID {
			break
		}
	}
	if !entryFound {
		return fmt.Errorf("entry %q not found", *entryID)
	}
	if !entryActive {
		return fmt.Errorf("entry %q is not on the active branch", *entryID)
	}
	id := fs.Arg(0)
	if *entryID != "" {
		id += "-" + *entryID
	}
	c, err := evals.CaptureCase(id, msgs)
	if err != nil {
		return err
	}
	if err := evals.AppendCase(fs.Arg(1), c); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "captured %s into %s\n", c.ID, fs.Arg(1))
	return nil
}

type junitSuites struct {
	XMLName  xml.Name     `xml:"testsuites"`
	Tests    int          `xml:"tests,attr"`
	Failures int          `xml:"failures,attr"`
	Suites   []junitSuite `xml:"testsuite"`
}

type junitSuite struct {
	Name     string      `xml:"name,attr"`
	Tests    int         `xml:"tests,attr"`
	Failures int         `xml:"failures,attr"`
	TestCase []junitCase `xml:"testcase"`
}

type junitCase struct {
	Name    string `xml:"name,attr"`
	Failure *struct {
		Message string `xml:"message,attr"`
	} `xml:"failure,omitempty"`
}

func runEvalsCI(ctx context.Context, args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("evals ci", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	configPath := fs.String("config", filepath.Join(".threads3", "evals.yaml"), "evals YAML config")
	junitPath := fs.String("junit", "", "write JUnit XML")
	markdownPath := fs.String("markdown", "", "write Markdown summary")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("evals ci accepts no positional arguments")
	}
	cfg, err := evals.LoadCIConfig(*configPath)
	if err != nil {
		return err
	}
	var failures []string
	var junit junitSuites
	var md strings.Builder
	md.WriteString("# threads3 evals\n\n")
	for _, suite := range cfg.Suites {
		ds, err := evals.LoadDataset(suite.Dataset)
		if err != nil {
			return fmt.Errorf("%s dataset: %w", suite.Dataset, err)
		}
		elist, err := ciEvaluators(suite)
		if err != nil {
			return err
		}
		exp, err := evals.Run(ctx, evals.Config{Dataset: ds, Target: evals.CommandTarget(suite.Target), Evaluators: elist, Concurrency: suite.Concurrency, Repeats: suite.Repeats, Metadata: suite.Metadata})
		if err != nil {
			return fmt.Errorf("%s: %w", suite.Dataset, err)
		}
		var baseline *evals.Experiment
		if suite.Baseline != "" {
			b, err := evals.LoadExperiment(suite.Baseline)
			if err != nil {
				return fmt.Errorf("%s baseline: %w", suite.Dataset, err)
			}
			baseline = &b
		}
		gateErr := evals.CheckGate(exp, suite.Gate, baseline)
		if suite.Output != "" {
			if err := evals.SaveExperiment(suite.Output, exp); err != nil {
				return err
			}
		}
		js := junitSuite{Name: suite.Dataset, Tests: len(exp.Cases)}
		for _, cr := range exp.Cases {
			jc := junitCase{Name: cr.Case.ID}
			if cr.Error != "" {
				jc.Failure = &struct {
					Message string `xml:"message,attr"`
				}{Message: cr.Error}
				js.Failures++
			}
			js.TestCase = append(js.TestCase, jc)
		}
		if gateErr != nil {
			jc := junitCase{Name: suite.Dataset + " gate"}
			jc.Failure = &struct {
				Message string `xml:"message,attr"`
			}{Message: gateErr.Error()}
			js.TestCase = append(js.TestCase, jc)
			js.Tests++
			js.Failures++
			failures = append(failures, suite.Dataset+": "+gateErr.Error())
		}
		junit.Tests += js.Tests
		junit.Failures += js.Failures
		junit.Suites = append(junit.Suites, js)
		fmt.Fprintf(stdout, "%s mean %.3f cost-known %v p95 %dms errors %d\n", suite.Dataset, exp.Summary.MeanScore, exp.Summary.CostKnown, exp.Summary.LatencyP95MS, exp.Summary.Errors)
		fmt.Fprintf(&md, "- `%s`: mean %.3f, p95 %dms, errors %d", suite.Dataset, exp.Summary.MeanScore, exp.Summary.LatencyP95MS, exp.Summary.Errors)
		if gateErr != nil {
			fmt.Fprintf(&md, " — **failed**: %s", gateErr)
		}
		md.WriteString("\n")
	}
	if *junitPath != "" {
		data, err := xml.MarshalIndent(junit, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(*junitPath, append([]byte(xml.Header), append(data, '\n')...), 0o600); err != nil {
			return err
		}
	}
	if *markdownPath != "" {
		if err := os.WriteFile(*markdownPath, []byte(md.String()), 0o600); err != nil {
			return err
		}
	}
	if len(failures) != 0 {
		return errors.New(strings.Join(failures, "; "))
	}
	return nil
}

func ciEvaluators(suite evals.SuiteConfig) ([]evals.Evaluator, error) {
	var out []evals.Evaluator
	for _, name := range suite.Evaluators {
		switch strings.ToLower(name) {
		case "exact_match":
			out = append(out, evals.ExactMatch())
		case "json_schema":
			out = append(out, evals.ExpectedJSONSchema())
		case "trajectory":
			out = append(out, evals.Trajectory(evals.Subset))
		case "trajectory_exact":
			out = append(out, evals.Trajectory(evals.TrajectoryExact))
		case "tool_accuracy":
			out = append(out, evals.ToolAccuracy())
		case "cost":
			if suite.Gate.MaxCostUSD == 0 {
				return nil, fmt.Errorf("%s: cost evaluator needs gate.max_cost_usd", suite.Dataset)
			}
			out = append(out, evals.Cost(suite.Gate.MaxCostUSD))
		case "latency":
			if suite.Gate.MaxLatencyMS == 0 {
				return nil, fmt.Errorf("%s: latency evaluator needs gate.max_latency_ms", suite.Dataset)
			}
			out = append(out, evals.Latency(time.Duration(suite.Gate.MaxLatencyMS)*time.Millisecond))
		case "llm_judge":
			m, err := provider.Open(suite.JudgeModel)
			if err != nil {
				return nil, err
			}
			criteria := suite.JudgeRule
			if criteria == "" {
				criteria = "Score whether the answer correctly satisfies the input."
			}
			out = append(out, evals.LLMJudge(m, criteria))
		default:
			return nil, fmt.Errorf("%s: unknown evaluator %q", suite.Dataset, name)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s: no evaluators", suite.Dataset)
	}
	return out, nil
}

func serverFlag(fs *flag.FlagSet) *string {
	return fs.String("server", "", "dev server URL (default THREADS3_DEV_SERVER or http://"+defaultDevAddr+")")
}

func tokenFlag(fs *flag.FlagSet) *string {
	return fs.String("token", "", "bearer token (default THREADS3_DEV_TOKEN)")
}

func serverURL(flagValue string) string {
	if flagValue != "" {
		return strings.TrimRight(flagValue, "/")
	}
	if v := os.Getenv("THREADS3_DEV_SERVER"); v != "" {
		return strings.TrimRight(v, "/")
	}
	return "http://" + defaultDevAddr
}

type cliClient struct {
	base  string
	token string
	hc    *http.Client
}

func (c cliClient) do(ctx context.Context, method, path string, body any, out any) error {
	var rdr io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, rdr)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		var e struct {
			Error string `json:"error"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&e)
		if e.Error == "" {
			e.Error = resp.Status
		}
		return errors.New(e.Error)
	}
	if out == nil {
		io.Copy(io.Discard, resp.Body)
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func newClient(serverFlagValue, tokenFlagValue string) (cliClient, error) {
	base := serverURL(serverFlagValue)
	token := tokenFlagValue
	if token == "" {
		token = os.Getenv("THREADS3_DEV_TOKEN")
	}
	u, err := url.Parse(base)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return cliClient{}, errors.New("server must be a plain http(s) URL")
	}
	if token != "" && u.Scheme == "http" && !loopbackHost(u.Hostname()) {
		return cliClient{}, errors.New("refusing to send a bearer token over non-loopback plain HTTP")
	}
	hc := &http.Client{
		Timeout: 15 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return cliClient{base: base, token: token, hc: hc}, nil
}

type cliEntry struct {
	ID     string          `json:"id"`
	Parent string          `json:"parent,omitempty"`
	Seq    int64           `json:"seq"`
	Time   time.Time       `json:"time"`
	Type   string          `json:"type"`
	Data   json.RawMessage `json:"data"`
	Active bool            `json:"active"`
}

type cliTree struct {
	Leaf      string     `json:"leaf"`
	Total     int        `json:"total"`
	Entries   []cliEntry `json:"entries"`
	Truncated bool       `json:"truncated"`
}

func getTree(ctx context.Context, c cliClient, thread string) (cliTree, error) {
	var out cliTree
	err := c.do(ctx, "GET", "/v1/dev/threads/"+url.PathEscape(thread)+"/tree", nil, &out)
	return out, err
}

func runLogs(ctx context.Context, args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("logs", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	server := serverFlag(fs)
	token := tokenFlag(fs)
	limit := fs.Int("limit", 0, "maximum entries (0 = all returned by the server)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("logs needs exactly one thread id")
	}
	if *limit < 0 {
		return errors.New("limit must not be negative")
	}
	client, err := newClient(*server, *token)
	if err != nil {
		return err
	}
	tree, err := getTree(ctx, client, fs.Arg(0))
	if err != nil {
		return err
	}
	entries := tree.Entries
	if *limit > 0 && len(entries) > *limit {
		entries = entries[len(entries)-*limit:]
	}
	enc := json.NewEncoder(stdout)
	for _, e := range entries {
		if err := enc.Encode(e); err != nil {
			return err
		}
	}
	return nil
}

func entrySummary(e cliEntry) string {
	switch e.Type {
	case log.Message.Name():
		var m schema.Message
		if json.Unmarshal(e.Data, &m) == nil {
			text := schema.Text(m.Content)
			if r := []rune(text); len(r) > 72 {
				text = string(r[:69]) + "..."
			}
			return string(m.Role) + " " + strconvQuote(text)
		}
	case log.Step.Name():
		var d log.StepData
		if json.Unmarshal(e.Data, &d) == nil {
			return "step " + d.Key
		}
	case log.Await.Name():
		var d log.AwaitData
		if json.Unmarshal(e.Data, &d) == nil {
			return "await " + d.Key
		}
	case log.Effect.Name():
		var d log.EffectData
		if json.Unmarshal(e.Data, &d) == nil {
			return string(d.Phase) + " " + d.Key
		}
	}
	return e.Type
}

func strconvQuote(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

func runTree(ctx context.Context, args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("tree", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	server := serverFlag(fs)
	token := tokenFlag(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("tree needs exactly one thread id")
	}
	client, err := newClient(*server, *token)
	if err != nil {
		return err
	}
	tree, err := getTree(ctx, client, fs.Arg(0))
	if err != nil {
		return err
	}
	children := map[string][]cliEntry{}
	var roots []cliEntry
	present := map[string]bool{}
	for _, e := range tree.Entries {
		present[e.ID] = true
	}
	for _, e := range tree.Entries {
		if e.Parent == "" || !present[e.Parent] {
			roots = append(roots, e)
		} else {
			children[e.Parent] = append(children[e.Parent], e)
		}
	}
	for parent := range children {
		sort.Slice(children[parent], func(i, j int) bool { return children[parent][i].Seq < children[parent][j].Seq })
	}
	var walk func(e cliEntry, prefix string, last bool)
	walk = func(e cliEntry, prefix string, last bool) {
		mark := " "
		if e.Active {
			mark = "*"
		}
		branch := "└── "
		next := prefix + "    "
		if !last {
			branch = "├── "
			next = prefix + "│   "
		}
		fmt.Fprintf(stdout, "%s%s%s #%d %s %s\n", prefix, branch, mark, e.Seq, e.ID, entrySummary(e))
		kids := children[e.ID]
		for i, kid := range kids {
			walk(kid, next, i == len(kids)-1)
		}
	}
	for i, root := range roots {
		walk(root, "", i == len(roots)-1)
	}
	if tree.Truncated {
		fmt.Fprintln(stdout, "… truncated by server limit")
	}
	return nil
}

func runFork(ctx context.Context, args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("fork", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	server := serverFlag(fs)
	token := tokenFlag(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() < 2 || fs.NArg() > 3 {
		return errors.New("fork needs THREAD ENTRY [NEW-ID]")
	}
	body := map[string]string{"at": fs.Arg(1)}
	if fs.NArg() == 3 {
		body["id"] = fs.Arg(2)
	}
	var out struct {
		ID string `json:"id"`
	}
	client, err := newClient(*server, *token)
	if err != nil {
		return err
	}
	if err := client.do(ctx, "POST", "/v1/dev/threads/"+url.PathEscape(fs.Arg(0))+"/fork", body, &out); err != nil {
		return err
	}
	fmt.Fprintln(stdout, out.ID)
	return nil
}
