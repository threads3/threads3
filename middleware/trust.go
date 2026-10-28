package middleware

import (
	"os"
	"path/filepath"

	"github.com/threads3/framework/internal/trustpin"
)

const trustFile = "trusted-middleware.json"

// ProjectPath returns <workspace>/.threads3/middleware.json.
func ProjectPath(workspace string) string {
	if workspace == "" {
		return ""
	}
	return filepath.Join(workspace, ".threads3", "middleware.json")
}

// CheckProject reports the status of <workspace>/.threads3/middleware.json:
// whether it exists, whether its SHA-256 digest is pinned in
// <configDir>/trusted-middleware.json, and its raw preview.
func CheckProject(configDir, workspace string) (path string, exists, trusted bool, preview string, err error) {
	path = ProjectPath(workspace)
	if path == "" {
		return "", false, false, "", nil
	}
	raw, rerr := os.ReadFile(path)
	if os.IsNotExist(rerr) {
		return path, false, false, "", nil
	}
	if rerr != nil {
		return path, false, false, "", rerr
	}
	preview = string(raw)
	if len(preview) > 8192 {
		preview = preview[:8192]
	}
	abs, aerr := filepath.Abs(workspace)
	if aerr != nil {
		return path, true, false, preview, aerr
	}
	ok, cerr := trustpin.Check(configDir, trustFile, abs, path)
	return path, true, ok, preview, cerr
}

// TrustProject pins the current SHA-256 digest of
// <workspace>/.threads3/middleware.json in <configDir>/trusted-middleware.json.
func TrustProject(configDir, workspace string) (string, error) {
	path := ProjectPath(workspace)
	abs, err := filepath.Abs(workspace)
	if err != nil {
		return "", err
	}
	return trustpin.Pin(configDir, trustFile, abs, path)
}
