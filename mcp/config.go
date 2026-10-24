package mcp

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/threads3/framework/internal/configdir"
)

// ConfigDir resolves the threads3 config directory:
// $THREADS3_CONFIG_DIR, else $XDG_CONFIG_HOME/threads3, else
// ~/.config/threads3. Same rule as internal/configdir.
func ConfigDir() string {
	return configdir.Dir()
}

// fileConfig is the on-disk mcp.json shape.
type fileConfig struct {
	MCPServers map[string]ServerConfig `json:"mcpServers"`
}

// LoadResult reports what Load produced, including skipped entries.
type LoadResult struct {
	Configs []ServerConfig
	// Skipped lists entries dropped for policy (untrusted project
	// config, disabled flag, or both command+url set).
	Skipped []string
}

// Load reads ~/.config/threads3/mcp.json (configDir) and
// <workspace>/.threads3/mcp.json (trusted only). The project file is
// skipped unless its (workspace abs path → file sha256) pair is
// recorded in <configDir>/trusted-mcp.json via `threads3 mcp trust`.
// ${env:NAME} references are expanded during load; callers must never
// put expanded values into events or logs.
func Load(configDir, workspace string) (*LoadResult, error) {
	res := &LoadResult{}
	userPath := filepath.Join(configDir, "mcp.json")
	if err := loadFile(userPath, false, res); err != nil {
		return nil, err
	}
	projPath := ""
	if workspace != "" {
		projPath = filepath.Join(workspace, ".threads3", "mcp.json")
	}
	if projPath != "" && fileExists(projPath) {
		trusted, err := isTrusted(configDir, workspace, projPath)
		if err != nil {
			return nil, err
		}
		if !trusted {
			res.Skipped = append(res.Skipped,
				fmt.Sprintf("project config %s skipped (untrusted — run `threads3 mcp trust`)", projPath))
		} else if err := loadFile(projPath, true, res); err != nil {
			return nil, err
		}
	}
	// Deterministic order by server name.
	sort.Slice(res.Configs, func(i, j int) bool { return res.Configs[i].Name < res.Configs[j].Name })
	return res, nil
}

func loadFile(path string, project bool, res *LoadResult) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("mcp config %s: %w", path, err)
	}
	var fc fileConfig
	if err := json.Unmarshal(raw, &fc); err != nil {
		return fmt.Errorf("mcp config %s: %w", path, err)
	}
	names := make([]string, 0, len(fc.MCPServers))
	for n := range fc.MCPServers {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		cfg := fc.MCPServers[n]
		cfg.Name = n
		cfg.Project = project
		expandEnv(&cfg)
		switch {
		case cfg.Disabled:
			res.Skipped = append(res.Skipped, fmt.Sprintf("server %s skipped (disabled)", n))
		case (cfg.Command == "") == (cfg.URL == ""):
			res.Skipped = append(res.Skipped,
				fmt.Sprintf("server %s skipped (exactly one of command/url required)", n))
		default:
			res.Configs = append(res.Configs, cfg)
		}
	}
	return nil
}

// expandEnv replaces ${env:NAME} references in all string fields.
func expandEnv(cfg *ServerConfig) {
	ex := func(s string) string {
		return os.Expand(s, func(name string) string {
			if !strings.HasPrefix(name, "env:") {
				return "${" + name + "}"
			}
			return os.Getenv(strings.TrimPrefix(name, "env:"))
		})
	}
	cfg.Command = ex(cfg.Command)
	cfg.URL = ex(cfg.URL)
	for i := range cfg.Args {
		cfg.Args[i] = ex(cfg.Args[i])
	}
	for k, v := range cfg.Env {
		cfg.Env[k] = ex(v)
	}
	for k, v := range cfg.Headers {
		cfg.Headers[k] = ex(v)
	}
}

// trustedFile is trusted-mcp.json: workspace abs path -> mcp.json
// sha256 hex.
type trustedFile struct {
	Trusted map[string]string `json:"trusted"`
}

func isTrusted(configDir, workspace, projPath string) (bool, error) {
	raw, err := os.ReadFile(projPath)
	if err != nil {
		return false, err
	}
	sum := sha256.Sum256(raw)
	abs, err := filepath.Abs(workspace)
	if err != nil {
		return false, err
	}
	tf, err := readTrusted(configDir)
	if err != nil {
		return false, err
	}
	return tf.Trusted[abs] == hex.EncodeToString(sum[:]), nil
}

func readTrusted(configDir string) (*trustedFile, error) {
	tf := &trustedFile{Trusted: map[string]string{}}
	raw, err := os.ReadFile(filepath.Join(configDir, "trusted-mcp.json"))
	if os.IsNotExist(err) {
		return tf, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(raw, tf); err != nil {
		return nil, fmt.Errorf("trusted-mcp.json: %w", err)
	}
	return tf, nil
}

// TrustProject records the current <workspace>/.threads3/mcp.json
// digest into <configDir>/trusted-mcp.json. It returns the recorded
// digest.
func TrustProject(configDir, workspace string) (string, error) {
	projPath := filepath.Join(workspace, ".threads3", "mcp.json")
	raw, err := os.ReadFile(projPath)
	if err != nil {
		return "", fmt.Errorf("mcp trust: read %s: %w", projPath, err)
	}
	abs, err := filepath.Abs(workspace)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	digest := hex.EncodeToString(sum[:])
	tf, err := readTrusted(configDir)
	if err != nil {
		return "", err
	}
	tf.Trusted[abs] = digest
	out, err := json.MarshalIndent(tf, "", "  ")
	if err != nil {
		return "", err
	}
	tmp := filepath.Join(configDir, ".trusted-mcp.json.tmp")
	if err := os.MkdirAll(configDir, 0o700); err != nil {
		return "", err
	}
	if err := os.WriteFile(tmp, out, 0o600); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, filepath.Join(configDir, "trusted-mcp.json")); err != nil {
		return "", err
	}
	return digest, nil
}

func fileExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}
