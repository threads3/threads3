package deep_test

import (
	"context"
	"strings"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/model/fake"
)

type fakeBrowser struct{ page string }

func (b *fakeBrowser) Navigate(_ context.Context, u string) (string, error) {
	b.page = u
	return "Example", nil
}
func (b *fakeBrowser) Act(_ context.Context, i string) (string, error) { return "did: " + i, nil }
func (b *fakeBrowser) Extract(_ context.Context, i string) (string, error) {
	return "price on " + b.page + " is 42", nil
}
func (b *fakeBrowser) Observe(context.Context) (string, error)    { return "[button] Buy", nil }
func (b *fakeBrowser) Screenshot(context.Context) ([]byte, error) { return []byte("\x89PNG"), nil }

type browsers struct{ opened []string }

func (p *browsers) Open(_ context.Context, key string) (deep.BrowserSession, error) {
	p.opened = append(p.opened, key)
	return &fakeBrowser{}, nil
}
func (p *browsers) Close(context.Context, string) error { return nil }

func TestBrowserTools(t *testing.T) {
	p := &browsers{}
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("n1", "browser_navigate", `{"url":"https://shop.example.com/item"}`),
		call("n2", "browser_navigate", `{"url":"https://evil.test/"}`),
		call("x1", "browser_extract", `{"instruction":"the price"}`),
		text("42"),
	}})
	a, err := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(),
		deep.WithMiddleware(deep.Browser(deep.BrowserConfig{Provider: p, AllowedDomains: []string{"example.com"}})))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("price?"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(toolText(res, "x1"), "price on https://shop.example.com/item is 42") || !strings.Contains(toolText(res, "x1"), "untrusted") {
		t.Fatalf("extract: %q", toolText(res, "x1"))
	}
	if !strings.Contains(toolText(res, "n2"), "not allowed") || len(p.opened) != 1 || p.opened[0] != "thread:t" {
		t.Fatalf("n2=%q opened=%v", toolText(res, "n2"), p.opened)
	}
}
