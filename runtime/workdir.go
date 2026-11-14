package runtime

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/schema"
)

// checkWorkdir validates a definition's Workdir: empty selects the engine
// workdir; otherwise it must be an absolute, existing directory that, after
// Clean and EvalSymlinks, lies strictly inside one of Config.WorkdirRoots
// (also symlink-resolved) — never a root itself, never outside. With no
// roots configured every non-empty Workdir is rejected. It returns the
// resolved directory.
func (e *Engine) checkWorkdir(dir string) (string, error) {
	if dir == "" {
		return e.cfg.Workdir, nil
	}
	deny := func(why string) (string, error) {
		return "", schema.Errorf(schema.CodeInvalidInput, "workdir not allowed: %s", why)
	}
	if !filepath.IsAbs(dir) {
		return deny("must be an absolute path")
	}
	real, err := filepath.EvalSymlinks(filepath.Clean(dir))
	if err != nil {
		return deny("directory does not exist")
	}
	if fi, err := os.Stat(real); err != nil || !fi.IsDir() {
		return deny("not a directory")
	}
	for _, root := range e.cfg.WorkdirRoots {
		rr, err := filepath.EvalSymlinks(filepath.Clean(root))
		if err != nil {
			continue // a root that does not exist (yet) allows nothing
		}
		rel, err := filepath.Rel(rr, real)
		if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
			continue
		}
		return real, nil
	}
	return deny("outside the allowed roots")
}

// runWorkdir is the effective working directory of a run, re-checked at
// dispatch time (the directory may have been removed since Submit).
func (e *Engine) runWorkdir(def agent.Definition) (string, error) {
	return e.checkWorkdir(def.Workdir)
}
