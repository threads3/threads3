package config

import (
	"testing"
	"time"
)

func noEnv(string) string { return "" }

func TestDefaults(t *testing.T) {
	cfg, err := Load(nil, noEnv)
	if err != nil {
		t.Fatal(err)
	}
	if cfg != Defaults() {
		t.Fatalf("got %+v, want defaults", cfg)
	}
}

func TestFlags(t *testing.T) {
	cfg, err := Load([]string{"-addr", ":7000", "-workers", "9", "-verbose", "-timeout", "5s"}, noEnv)
	if err != nil {
		t.Fatal(err)
	}
	want := Config{Addr: ":7000", Workers: 9, Verbose: true, Timeout: 5 * time.Second}
	if cfg != want {
		t.Fatalf("got %+v, want %+v", cfg, want)
	}
}
