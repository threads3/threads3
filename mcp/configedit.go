// Config-file editing helpers: read/write mcp.json entries preserving
// unknown top-level keys and unknown fields inside each server entry
// (all entries are kept as raw JSON). Writes are atomic; the user file
// mode is 0600.
package mcp

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// ReadConfigFile returns the top-level keys of an mcp.json file (each as
// raw JSON, preserving unknown keys) and the raw server entries inside
// "mcpServers". Missing file → empty maps.
func ReadConfigFile(path string) (top map[string]json.RawMessage, servers map[string]json.RawMessage, err error) {
	top = map[string]json.RawMessage{}
	servers = map[string]json.RawMessage{}
	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return top, servers, nil
		}
		return nil, nil, fmt.Errorf("mcp config %s: %w", path, err)
	}
	if err := json.Unmarshal(raw, &top); err != nil {
		return nil, nil, fmt.Errorf("mcp config %s: %w", path, err)
	}
	if sub, ok := top["mcpServers"]; ok {
		if err := json.Unmarshal(sub, &servers); err != nil {
			return nil, nil, fmt.Errorf("mcp config %s mcpServers: %w", path, err)
		}
	}
	return top, servers, nil
}

// WriteConfigFile atomically writes the top-level object (0600).
func WriteConfigFile(path string, top map[string]json.RawMessage) error {
	out, err := json.MarshalIndent(top, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, out, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// PutServerEntry upserts a raw server entry under "mcpServers"/name,
// preserving every other key and entry.
func PutServerEntry(path, name string, entry json.RawMessage) error {
	if !json.Valid(entry) {
		return fmt.Errorf("mcp: invalid server entry JSON")
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, entry); err != nil {
		return err
	}
	top, servers, err := ReadConfigFile(path)
	if err != nil {
		return err
	}
	servers[name] = json.RawMessage(compact.Bytes())
	top["mcpServers"] = mustMarshal(servers)
	return WriteConfigFile(path, top)
}

// DeleteServerEntry removes name from "mcpServers"; reports whether it
// existed.
func DeleteServerEntry(path, name string) (bool, error) {
	top, servers, err := ReadConfigFile(path)
	if err != nil {
		return false, err
	}
	if _, ok := servers[name]; !ok {
		return false, nil
	}
	delete(servers, name)
	top["mcpServers"] = mustMarshal(servers)
	return true, WriteConfigFile(path, top)
}

func mustMarshal(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

// ProjectTrusted reports whether the workspace mcp.json currently
// matches the recorded trust digest.
func ProjectTrusted(configDir, workspace string) (bool, error) {
	projPath := filepath.Join(workspace, ".threads3", "mcp.json")
	if !fileExists(projPath) {
		return false, nil
	}
	return isTrusted(configDir, workspace, projPath)
}
