package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"text/template"

	"github.com/threads3/framework/version"
)

// newCmd scaffolds a deep-agent project: `threads3 new [-module m] [-model
// provider:model] [-framework ../framework] <dir>`.
func newCmd(args []string) {
	if err := scaffold(args, os.Stdout); err != nil {
		fatal(err)
	}
}

var modulePath = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._~/-]*$`)

func scaffold(args []string, out *os.File) error {
	fs := flag.NewFlagSet("new", flag.ContinueOnError)
	module := fs.String("module", "", "Go module path (default: the directory name)")
	modelSpec := fs.String("model", "anthropic:claude-sonnet-4-5", `default "provider:model" (keys come from env vars)`)
	framework := fs.String("framework", "", "local framework checkout to use via a replace directive (before a release)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("usage: threads3 new [-module path] [-model provider:model] [-framework dir] <dir>")
	}
	dir := fs.Arg(0)
	if *module == "" {
		*module = filepath.Base(filepath.Clean(dir))
	}
	if !modulePath.MatchString(*module) {
		return fmt.Errorf("invalid module path %q", *module)
	}
	if _, err := os.Stat(dir); err == nil {
		if ents, _ := os.ReadDir(dir); len(ents) > 0 {
			return fmt.Errorf("%s exists and is not empty", dir)
		}
	}
	replace := ""
	if *framework != "" {
		abs, err := filepath.Abs(*framework)
		if err != nil {
			return err
		}
		if _, err := os.Stat(filepath.Join(abs, "go.mod")); err != nil {
			return fmt.Errorf("-framework %s: no go.mod", abs)
		}
		replace = abs
	}
	data := struct{ Module, Model, Version, Replace string }{*module, *modelSpec, "v" + strings.TrimPrefix(version.Version, "v"), replace}
	files := map[string]string{"go.mod": goModTmpl, "main.go": mainTmpl, "main_test.go": testTmpl, "README.md": readmeTmpl, ".gitignore": ".threads3/\n"}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	for name, body := range files {
		// [[ ]] delimiters: the Go templates contain composite literals ({{...}})
		t := template.Must(template.New(name).Delims("[[", "]]").Parse(body))
		f, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			return err
		}
		err = t.Execute(f, data)
		f.Close()
		if err != nil {
			return err
		}
	}
	fmt.Fprintf(out, "created %s (module %s)\n\n  cd %s\n  go mod tidy\n  export ANTHROPIC_API_KEY=...   # or OPENAI_API_KEY / OPENROUTER_API_KEY with -model\n  go run . \"Summarize the latest Go release notes\"\n", dir, *module, dir)
	return nil
}

const goModTmpl = `module [[.Module]]

go 1.25

require github.com/threads3/framework [[.Version]]
[[if .Replace]]
replace github.com/threads3/framework => [[.Replace]]
[[end]]`

const mainTmpl = `// [[.Module]]: a deep agent (planning, files, sub-agents, approvals) built
// with github.com/threads3/framework/deep. API keys come from env vars.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/model/provider"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/tool"
)

type clockIn struct {
	Zone string ` + "`json:\"zone\" desc:\"IANA time zone, e.g. Europe/Oslo\"`" + `
}

// clock is an example tool: typed input, schema derived from the struct.
var clock = tool.Typed(tool.Spec{Name: "clock", Version: "1", Description: "Current time in a time zone", Effect: tool.EffectReadOnly},
	func(_ context.Context, _ tool.Call, in clockIn) (tool.Result, error) {
		loc, err := time.LoadLocation(in.Zone)
		if err != nil {
			return tool.TextResult(err.Error(), true), nil
		}
		return tool.TextResult(time.Now().In(loc).Format(time.RFC1123), false), nil
	})

// newAgent builds the agent; tests pass a scripted model.
func newAgent(m model.Model, opts ...deep.Option) (*deep.Agent, error) {
	return deep.New(m, append([]deep.Option{
		deep.WithSystemPrompt("You are a helpful assistant. Plan multi-step work and keep notes in files."),
		deep.WithTools(clock),
	}, opts...)...)
}

func main() {
	modelSpec := flag.String("model", "[[.Model]]", "provider:model")
	thread := flag.String("thread", "main", "conversation thread (kept in .threads3/deep.db)")
	flag.Parse()
	prompt := strings.Join(flag.Args(), " ")
	if prompt == "" {
		prompt = "What time is it in Tokyo?"
	}
	m, err := provider.Open(*modelSpec)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	a, err := newAgent(m)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer a.Close()

	in := agentkit.Prompt(prompt)
	for {
		var res agentkit.Result
		for ev, err := range a.Stream(context.Background(), *thread, in) {
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			switch ev.Kind {
			case agentkit.EventText:
				fmt.Print(ev.Text)
			case agentkit.EventInterrupt:
				res.Interrupts = ev.Interrupts
			}
		}
		fmt.Println()
		if len(res.Interrupts) == 0 {
			return
		}
		// a tool call waits for approval (deep.WithInterruptOn): ask on stdin
		in = agentkit.Decide(&res, func(r agentkit.ApprovalRequest) agentkit.Decision {
			fmt.Printf("approve %s %s? [y/N] ", r.Tool, r.Args)
			var yes string
			fmt.Scanln(&yes)
			if strings.HasPrefix(strings.ToLower(yes), "y") {
				return agentkit.Decision{Type: agentkit.Approve}
			}
			return agentkit.Decision{Type: agentkit.Reject}
		})
	}
}
`

const testTmpl = `package main

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/schema"
)

// Agents are tested with a scripted model: no network, no keys.
func TestAgentUsesClock(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{{
			Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "clock", Input: json.RawMessage(` + "`" + `{"zone":"Asia/Tokyo"}` + "`" + `)}}}},
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
			Content: []schema.Block{{Type: schema.BlockText, Text: "It is evening in Tokyo."}}}},
	}})
	a, err := newAgent(m, deep.InMemory())
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	res, err := a.Invoke(context.Background(), "", agentkit.Prompt("time in Tokyo?"))
	if err != nil || !strings.Contains(res.Text(), "Tokyo") {
		t.Fatalf("%q %v", res.Text(), err)
	}
}
`

const readmeTmpl = "# [[.Module]]\n\nA deep agent built with [threads3](https://github.com/threads3/framework).\n\n" +
	"```sh\nexport ANTHROPIC_API_KEY=...        # or: -model openai:gpt-5 with OPENAI_API_KEY\ngo run . \"What time is it in Tokyo?\"\ngo test ./...                       # scripted model, no keys needed\n```\n\n" +
	"Threads persist in `.threads3/deep.db`: run again with `-thread main` to continue the conversation.\n"
