// Package trustpin is the shared sha256-pinned trust model for config
// files a workspace may ship (<ws>/.threads3/mcp.json, hooks.json, …):
// <configDir>/<storeFile> maps the workspace abs path to the pinned file
// digest. A project file only applies while its current content hashes
// to the recorded digest.
package trustpin

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

type trustedFile struct {
	Trusted map[string]string `json:"trusted"`
}

// CheckBytes reports whether raw matches the digest pinned for key
// (usually the workspace abs path) in configDir/storeFile.
func CheckBytes(configDir, storeFile, key string, raw []byte) (bool, error) {
	sum := sha256.Sum256(raw)
	tf, err := read(configDir, storeFile)
	if err != nil {
		return false, err
	}
	return tf.Trusted[key] == hex.EncodeToString(sum[:]), nil
}

// Check reports whether target's current bytes match the digest pinned
// for key (usually the workspace abs path) in configDir/storeFile.
func Check(configDir, storeFile, key, target string) (bool, error) {
	raw, err := os.ReadFile(target)
	if err != nil {
		return false, err
	}
	return CheckBytes(configDir, storeFile, key, raw)
}

// PinBytes records the sha256 of raw under key in configDir/storeFile
// (atomic write, 0600) and returns the digest.
func PinBytes(configDir, storeFile, key string, raw []byte) (string, error) {
	sum := sha256.Sum256(raw)
	digest := hex.EncodeToString(sum[:])
	tf, err := read(configDir, storeFile)
	if err != nil {
		return "", err
	}
	tf.Trusted[key] = digest
	out, err := json.MarshalIndent(tf, "", "  ")
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(configDir, 0o700); err != nil {
		return "", err
	}
	tmp := filepath.Join(configDir, "."+storeFile+".tmp")
	if err := os.WriteFile(tmp, out, 0o600); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, filepath.Join(configDir, storeFile)); err != nil {
		return "", err
	}
	return digest, nil
}

// Pin records the sha256 of target's current bytes under key in
// configDir/storeFile (atomic write, 0600) and returns the digest.
func Pin(configDir, storeFile, key, target string) (string, error) {
	raw, err := os.ReadFile(target)
	if err != nil {
		return "", fmt.Errorf("trust: read %s: %w", target, err)
	}
	return PinBytes(configDir, storeFile, key, raw)
}

func read(configDir, storeFile string) (*trustedFile, error) {
	tf := &trustedFile{Trusted: map[string]string{}}
	raw, err := os.ReadFile(filepath.Join(configDir, storeFile))
	if os.IsNotExist(err) {
		return tf, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(raw, tf); err != nil {
		return nil, fmt.Errorf("%s: %w", storeFile, err)
	}
	return tf, nil
}
