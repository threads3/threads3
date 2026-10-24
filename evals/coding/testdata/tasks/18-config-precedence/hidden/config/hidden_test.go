package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func writeFile(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "c.json")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestHiddenExampleFile(t *testing.T) {
	cfg, err := Load([]string{"-config", "testdata/example.json"}, env(nil))
	if err != nil {
		t.Fatalf("example.json: %v", err)
	}
	want := Config{Addr: ":9090", Workers: 6, Verbose: true, Timeout: 45 * time.Second}
	if cfg != want {
		t.Fatalf("got %+v, want %+v", cfg, want)
	}
	cfg, err = Load(nil, env(map[string]string{"APP_CONFIG": "testdata/example.json"}))
	if err != nil || cfg != want {
		t.Fatalf("via APP_CONFIG: %+v %v", cfg, err)
	}
}

func TestHiddenPrecedence(t *testing.T) {
	file := writeFile(t, `{"addr": ":1111", "workers": 3, "verbose": true, "timeout": "10s"}`)
	cases := []struct {
		name string
		args []string
		env  map[string]string
		want Config
	}{
		{"file over defaults", []string{"-config", file}, nil, Config{":1111", 3, true, 10 * time.Second}},
		{"env over file", []string{"-config", file}, map[string]string{"APP_WORKERS": "8", "APP_TIMEOUT": "20s", "APP_ADDR": ":2222"},
			Config{":2222", 8, true, 20 * time.Second}},
		{"flags over env", []string{"-config", file, "-workers", "2", "-addr", ":3333", "-timeout", "1m"},
			map[string]string{"APP_WORKERS": "8", "APP_ADDR": ":2222", "APP_TIMEOUT": "20s"}, Config{":3333", 2, true, time.Minute}},
		{"explicit zero flag wins", []string{"-config", file, "-workers=0", "-verbose=false"},
			map[string]string{"APP_WORKERS": "8", "APP_VERBOSE": "true"}, Config{":1111", 0, false, 10 * time.Second}},
		{"explicit zero env wins over file", []string{"-config", file}, map[string]string{"APP_WORKERS": "0", "APP_VERBOSE": "false"},
			Config{":1111", 0, false, 10 * time.Second}},
		{"env bool forms", nil, map[string]string{"APP_VERBOSE": "TRUE"}, Config{":8080", 4, true, 30 * time.Second}},
		{"env bool 0", []string{"-config", file}, map[string]string{"APP_VERBOSE": "0"}, Config{":1111", 3, false, 10 * time.Second}},
		{"-config beats APP_CONFIG", []string{"-config", file}, map[string]string{"APP_CONFIG": "testdata/example.json"},
			Config{":1111", 3, true, 10 * time.Second}},
		{"zero timeout flag", []string{"-config", file, "-timeout=0s"}, nil, Config{":1111", 3, true, 0}},
	}
	for _, tc := range cases {
		cfg, err := Load(tc.args, env(tc.env))
		if err != nil {
			t.Errorf("%s: %v", tc.name, err)
			continue
		}
		if cfg != tc.want {
			t.Errorf("%s: got %+v, want %+v", tc.name, cfg, tc.want)
		}
	}
}

func TestHiddenPartialFileKeepsDefaults(t *testing.T) {
	file := writeFile(t, `{"workers": 12}`)
	cfg, err := Load([]string{"-config", file}, env(nil))
	want := Defaults()
	want.Workers = 12
	if err != nil || cfg != want {
		t.Fatalf("got %+v %v, want %+v", cfg, err, want)
	}
}

func TestHiddenErrors(t *testing.T) {
	bad := []struct {
		name string
		args []string
		env  map[string]string
		file string
	}{
		{"bad env bool", nil, map[string]string{"APP_VERBOSE": "maybe"}, ""},
		{"bad env int", nil, map[string]string{"APP_WORKERS": "many"}, ""},
		{"bad env duration", nil, map[string]string{"APP_TIMEOUT": "soon"}, ""},
		{"bad file duration", nil, nil, `{"timeout": "later"}`},
		{"bad file json", nil, nil, `{"workers": }`},
		{"missing file", []string{"-config", "testdata/nope.json"}, nil, ""},
	}
	for _, tc := range bad {
		args := tc.args
		if tc.file != "" {
			args = append(args, "-config", writeFile(t, tc.file))
		}
		if _, err := Load(args, env(tc.env)); err == nil {
			t.Errorf("%s: expected an error", tc.name)
		}
	}
}
