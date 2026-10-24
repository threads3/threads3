// Package config loads the service configuration.
package config

import (
	"encoding/json"
	"flag"
	"os"
	"strconv"
	"time"
)

// Config is the service configuration.
type Config struct {
	Addr    string        `json:"addr"`
	Workers int           `json:"workers"`
	Verbose bool          `json:"verbose"`
	Timeout time.Duration `json:"timeout"`
}

// Defaults is the configuration used when nothing else is given.
func Defaults() Config {
	return Config{Addr: ":8080", Workers: 4, Verbose: false, Timeout: 30 * time.Second}
}

// Load builds the configuration. Precedence, highest first: command-line
// flags, environment variables (APP_ADDR, APP_WORKERS, APP_VERBOSE,
// APP_TIMEOUT), the JSON config file (path from -config, else APP_CONFIG),
// then Defaults. A value given explicitly at a higher level always wins,
// even when it equals the type's zero value (e.g. -verbose=false,
// -workers=0 or APP_WORKERS=0). Durations are Go duration strings ("45s")
// everywhere, including the config file.
func Load(args []string, getenv func(string) string) (Config, error) {
	cfg := Defaults()
	fs := flag.NewFlagSet("app", flag.ContinueOnError)
	path := fs.String("config", "", "config file")
	addr := fs.String("addr", "", "listen address")
	workers := fs.Int("workers", 0, "worker count")
	verbose := fs.Bool("verbose", false, "verbose logging")
	timeout := fs.Duration("timeout", 0, "request timeout")
	if err := fs.Parse(args); err != nil {
		return Config{}, err
	}
	p := *path
	if p == "" {
		p = getenv("APP_CONFIG")
	}
	if p != "" {
		b, err := os.ReadFile(p)
		if err != nil {
			return Config{}, err
		}
		if err := json.Unmarshal(b, &cfg); err != nil {
			return Config{}, err
		}
	}
	if *addr != "" {
		cfg.Addr = *addr
	}
	if *workers != 0 {
		cfg.Workers = *workers
	}
	if *verbose {
		cfg.Verbose = true
	}
	if *timeout != 0 {
		cfg.Timeout = *timeout
	}
	if v := getenv("APP_ADDR"); v != "" {
		cfg.Addr = v
	}
	if v := getenv("APP_WORKERS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return Config{}, err
		}
		cfg.Workers = n
	}
	if v := getenv("APP_VERBOSE"); v != "" {
		cfg.Verbose = v == "1" || v == "true"
	}
	if v := getenv("APP_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return Config{}, err
		}
		cfg.Timeout = d
	}
	return cfg, nil
}
