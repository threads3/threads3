package ext_test

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/threads3/threads3/ext"
	"github.com/threads3/threads3/tool"
)

type greetConfig struct {
	Greeting string `json:"greeting"`
	Tool     string `json:"tool"`
}

func init() {
	ext.Define("test/greeter", func(cfg ext.Config) (ext.Extension, error) {
		var c greetConfig
		if err := cfg.Decode(&c); err != nil {
			return nil, err
		}
		if c.Tool == "" {
			c.Tool = "greet"
		}
		return ext.Func("greeter", func(r *ext.Registry) error {
			if err := r.Prompt(r.Name(), c.Greeting); err != nil {
				return err
			}
			return r.Tool(echoTool(c.Tool, nil))
		}), nil
	})
}

const base = `
name: base
extensions:
  - id: hello
    use: test/greeter
    config:
      greeting: Hello
  - id: bye
    use: test/greeter
    config: {greeting: Bye, tool: wave}
`

const patch = `
extensions:
  - id: hello
    config: {greeting: Hi}
  - id: bye
    enabled: false
  - id: extra
    use: test/greeter
    config: {greeting: Yo, tool: nod}
`

func TestComposePatchesByID(t *testing.T) {
	b, err := ext.ParseLayer("base.yaml", []byte(base))
	if err != nil {
		t.Fatal(err)
	}
	p, err := ext.ParseLayer("project.yaml", []byte(patch))
	if err != nil {
		t.Fatal(err)
	}
	rows, err := ext.Compose(b, p)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 || rows[0].Config["greeting"] != "Hi" || rows[0].Use != "test/greeter" || rows[1].On() || rows[2].ID != "extra" {
		t.Fatalf("rows %+v", rows)
	}
	h, err := ext.Boot(b, p)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(h.Loaded(), []string{"hello", "extra"}) {
		t.Fatalf("loaded %v", h.Loaded())
	}
	var names []string
	for _, tl := range h.Tools() {
		names = append(names, tl.Spec().Name)
	}
	if !slices.Equal(names, []string{"greet", "nod"}) {
		t.Fatalf("tools %v", names)
	}
	out, err := ext.Dump(rows)
	if err != nil {
		t.Fatal(err)
	}
	again, err := ext.ParseLayer("dump", out)
	if err != nil {
		t.Fatalf("dump does not parse: %v\n%s", err, out)
	}
	if again2, _ := ext.Compose(again); len(again2) != 3 || again2[1].On() || !strings.Contains(string(out), "greeting: Hi") {
		t.Fatalf("dump:\n%s", out)
	}
}

func TestLayerErrors(t *testing.T) {
	cases := map[string]string{
		"unknown field": "extensions:\n  - id: a\n    use: x\n    colour: red\n",
		"no id":         "extensions:\n  - use: x\n",
		"duplicate id":  "extensions:\n  - {id: a, use: x}\n  - {id: a, use: x}\n",
		"two documents": "extensions:\n  - {id: a, use: x}\n---\nextensions:\n  - {id: b, use: x}\n",
	}
	for name, src := range cases {
		if _, err := ext.ParseLayer(name, []byte(src)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	l, _ := ext.ParseLayer("p", []byte("extensions:\n  - id: fresh\n"))
	if _, err := ext.Compose(l); err == nil {
		t.Error("new row without use accepted")
	}
	u, _ := ext.ParseLayer("u", []byte("extensions:\n  - {id: a, use: test/nope}\n"))
	if _, err := ext.Boot(u); !errors.Is(err, ext.ErrUnknown) {
		t.Errorf("unknown factory: %v", err)
	}
	c, _ := ext.ParseLayer("c", []byte("extensions:\n  - {id: a, use: test/greeter, config: {nope: 1}}\n"))
	if _, err := ext.Boot(c); err == nil || !strings.Contains(err.Error(), `row "a"`) {
		t.Errorf("bad config: %v", err)
	}
	if empty, err := ext.ParseLayer("empty", nil); err != nil || len(empty.Extensions) != 0 {
		t.Errorf("empty layer: %v %v", empty, err)
	}
	if !slices.Contains(ext.Defined(), "test/greeter") {
		t.Error("Defined misses test/greeter")
	}
	var _ tool.Tool = echoTool("x", nil)
}
