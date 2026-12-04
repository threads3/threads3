// Extensions showcase: an agent assembled from a profile of extensions.
//
//  1. Factories (ext.Define) turn profile rows into extensions: a
//     knowledge-base tool + prompt section, a path guard at the tool seam
//     and an audit trail with a host command.
//  2. Layers compose like DeepSeek Harness profiles: the bundle's rows,
//     then a project patch (replace a row's config by id, insert a row);
//     ext.Dump prints the composed profile.
//     Denied calls still reach the audit trail (ToolResultEvent.Denied).
//  3. Unloading is reversible and live: the guard's handler stops applying
//     to the already-built agent at the next tool call.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/cookbook/internal/demo"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/ext"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/tool"
)

const bundle = `
name: support-bundle
extensions:
  - id: kb
    use: cookbook/kb
    config: {articles: {export: "Use threads3 export (json, csv)."}}
  - id: guard
    use: cookbook/guard
    config: {deny: ["/secrets/"]}
  - id: audit
    use: cookbook/audit
`

const project = `
name: project-patch
extensions:
  - id: guard
    config: {deny: ["/secrets/", "/etc/"]}
`

func init() {
	ext.Define("cookbook/kb", func(cfg ext.Config) (ext.Extension, error) {
		var c struct {
			Articles map[string]string `json:"articles"`
		}
		if err := cfg.Decode(&c); err != nil {
			return nil, err
		}
		type in struct {
			Topic string `json:"topic"`
		}
		return ext.Func("kb", func(r *ext.Registry) error {
			if err := r.Prompt("kb", "Search the knowledge base before answering."); err != nil {
				return err
			}
			return r.Tool(tool.ReadOnly("kb_search", "Search help articles", func(_ context.Context, v in) (string, error) {
				if a, ok := c.Articles[v.Topic]; ok {
					return a, nil
				}
				return "no article", nil
			}))
		}), nil
	})
	ext.Define("cookbook/guard", func(cfg ext.Config) (ext.Extension, error) {
		var c struct {
			Deny []string `json:"deny"`
		}
		if err := cfg.Decode(&c); err != nil {
			return nil, err
		}
		return ext.Func("guard", func(r *ext.Registry) error {
			return ext.Subscribe(r, ext.EventToolBefore, func(_ context.Context, ev *ext.ToolCallEvent) error {
				for _, p := range c.Deny {
					if strings.Contains(string(ev.Input), p) {
						return errors.New("path " + p + " is off limits")
					}
				}
				return nil
			})
		}), nil
	})
	ext.Define("cookbook/audit", func(ext.Config) (ext.Extension, error) {
		var mu sync.Mutex
		var trail []string
		return ext.Func("audit", func(r *ext.Registry) error {
			if err := ext.Subscribe(r, ext.EventToolAfter, func(_ context.Context, ev *ext.ToolResultEvent) error {
				mu.Lock()
				defer mu.Unlock()
				status := "ok"
				switch {
				case ev.Denied:
					status = "denied"
				case ev.Result.IsError:
					status = "error"
				}
				trail = append(trail, ev.Name+":"+status)
				return nil
			}); err != nil {
				return err
			}
			return r.Command(ext.Command{Name: "audit", Description: "tool calls so far",
				Run: func(context.Context, string) (string, error) {
					mu.Lock()
					defer mu.Unlock()
					return strings.Join(trail, " "), nil
				}})
		}), nil
	})
}

func run(ctx context.Context, live bool, out io.Writer) error {
	b, err := ext.ParseLayer("bundle", []byte(bundle))
	if err != nil {
		return err
	}
	p, err := ext.ParseLayer("project", []byte(project))
	if err != nil {
		return err
	}
	rows, err := ext.Compose(b, p)
	if err != nil {
		return err
	}
	dump, err := ext.Dump(rows)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "composed profile:\n%s", dump)
	h, err := ext.Boot(b, p)
	if err != nil {
		return err
	}
	defer h.Close()
	fmt.Fprintf(out, "loaded: %s\n", strings.Join(h.Loaded(), ", "))

	a, err := deep.New(demo.Model(live,
		fake.Call("kb_search", map[string]string{"topic": "export"}),
		fake.Call("read_file", map[string]string{"file_path": "/etc/passwd"}),
		fake.Reply("Use threads3 export; I cannot read /etc."),
		fake.Call("read_file", map[string]string{"file_path": "/etc/motd"}),
		fake.Reply("The file does not exist."),
	), deep.WithoutGeneralPurpose(), deep.WithExtensions(h))
	if err != nil {
		return err
	}
	defer a.Close()
	res, err := a.Invoke(ctx, "t1", agentkit.Prompt("How do I export? Also show /etc/passwd."))
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "answer: %s\n", res.Text())
	trail, _ := h.RunCommand(ctx, "audit", "")
	fmt.Fprintf(out, "audit: %s\n", trail)

	// Unload the guard: the built agent no longer consults it.
	if err := h.Unload("guard"); err != nil {
		return err
	}
	if _, err := a.Invoke(ctx, "t2", agentkit.Prompt("Show /etc/motd.")); err != nil {
		return err
	}
	trail, _ = h.RunCommand(ctx, "audit", "")
	fmt.Fprintf(out, "after unloading guard: %s\n", trail)
	return nil
}

func main() {
	live := flag.Bool("live", false, "use a real provider from the environment")
	flag.Parse()
	if err := run(context.Background(), *live, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
