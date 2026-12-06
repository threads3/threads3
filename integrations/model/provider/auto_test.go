package provider

import (
	"testing"

	"github.com/threads3/threads3/model/catalog"
)

func TestOpenWithAutoBuildsVirtualModel(t *testing.T) {
	m, err := OpenWith("auto:cheap", Options{Getenv: func(string) string { return "" }})
	if err != nil {
		t.Fatal(err)
	}
	info := m.Info()
	if info.Provider != "auto" || info.Model != "cheap" {
		t.Fatalf("info %#v", info)
	}
	caps := m.Capabilities()
	if !caps.Tools || !caps.Images || caps.MaxContext == 0 {
		t.Fatalf("capabilities %#v", caps)
	}
}

func TestOpenWithUnknownAutoModel(t *testing.T) {
	if _, err := OpenWith("auto:nope", Options{Getenv: func(string) string { return "" }}); err == nil {
		t.Fatal("unknown auto model accepted")
	}
}

func TestCatalogConstrainsBuiltModel(t *testing.T) {
	m, err := OpenWith("openai:gpt-5-nano", Options{Getenv: func(string) string { return "" }, APIKey: "test"})
	if err != nil {
		t.Fatal(err)
	}
	entry, ok := catalog.DefaultCatalog().Lookup("openai:gpt-5-nano")
	if !ok {
		t.Skip("embedded catalog lacks gpt-5-nano")
	}
	if got := m.Capabilities().MaxContext; got == 0 || got > entry.Context {
		t.Fatalf("context %d not conservatively bounded by catalog %d", got, entry.Context)
	}
}
