package code

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/threads3/threads3/ext"
	"github.com/threads3/threads3/internal/trustpin"
)

const (
	maxProfileBytes    = 1 << 20
	projectProfileFile = "profile.yaml"
	userProfileFile    = "profile.yaml"
	profileTrustStore  = "trusted-code-profile.json"
)

// Profile is the composed extension profile of one coding environment.
// Close releases the extension host; close agents built from it first.
type Profile struct {
	Host          *ext.Host
	Rows          []ext.Row
	UserPath      string
	ProjectPath   string
	ProjectLoaded bool
}

// Close unloads the profile extensions.
func (p *Profile) Close() error {
	if p == nil || p.Host == nil {
		return nil
	}
	return p.Host.Close()
}

// UntrustedProfileError reports a project profile whose exact contents have
// not been pinned by the user.
type UntrustedProfileError struct {
	ProjectRoot string
	Path        string
}

func (e *UntrustedProfileError) Error() string {
	return fmt.Sprintf("project profile %s is not trusted; inspect it and run `threads3 trust --workdir %s`", e.Path, e.ProjectRoot)
}

// IsUntrustedProfile reports whether err is an untrusted project profile.
func IsUntrustedProfile(err error) bool {
	var u *UntrustedProfileError
	return errors.As(err, &u)
}

func readProfileBytes(path string) ([]byte, error) {
	st, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() {
		return nil, fmt.Errorf("profile %s is not a regular file", path)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxProfileBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxProfileBytes {
		return nil, fmt.Errorf("profile %s exceeds %d bytes", path, maxProfileBytes)
	}
	return raw, nil
}

func readProfileLayer(path string) (ext.Layer, []byte, bool, error) {
	raw, err := readProfileBytes(path)
	if err != nil {
		if os.IsNotExist(err) {
			return ext.Layer{}, nil, false, nil
		}
		return ext.Layer{}, nil, false, err
	}
	layer, err := ext.ParseLayer(filepath.Base(path), raw)
	if err != nil {
		return ext.Layer{}, nil, false, err
	}
	return layer, raw, true, nil
}

// TrustProjectProfile pins the exact current bytes of
// <projectRoot>/.threads3/profile.yaml for this project.
func TrustProjectProfile(configDir, projectRoot string) (string, error) {
	abs, err := filepath.Abs(projectRoot)
	if err != nil {
		return "", err
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		abs = resolved
	}
	target := filepath.Join(abs, ".threads3", projectProfileFile)
	raw, err := readProfileBytes(target)
	if err != nil {
		return "", err
	}
	return trustpin.PinBytes(configDir, profileTrustStore, abs, raw)
}

// LoadProfile reads the project and user profile layers, composes them in
// that order and boots their extensions. The project layer is
// <root>/.threads3/profile.yaml and loads only when its exact bytes are
// pinned with TrustProjectProfile. The user layer is <configDir>/profile.yaml
// and needs no pin because it is already user-owned configuration. Missing
// layers are ignored.
func LoadProfile(env *Environment) (*Profile, error) {
	if env == nil {
		return nil, errors.New("code: nil environment")
	}
	p := &Profile{
		UserPath:    filepath.Join(env.ConfigDir, userProfileFile),
		ProjectPath: filepath.Join(env.ProjectRoot, ".threads3", projectProfileFile),
	}
	var layers []ext.Layer
	project, projectRaw, ok, err := readProfileLayer(p.ProjectPath)
	if err != nil {
		return nil, err
	}
	if ok {
		trusted, err := trustpin.CheckBytes(env.ConfigDir, profileTrustStore, env.ProjectRoot, projectRaw)
		if err != nil {
			return nil, err
		}
		if !trusted {
			return nil, &UntrustedProfileError{ProjectRoot: env.ProjectRoot, Path: p.ProjectPath}
		}
		layers = append(layers, project)
		p.ProjectLoaded = true
	}
	user, _, ok, err := readProfileLayer(p.UserPath)
	if err != nil {
		return nil, err
	}
	if ok {
		layers = append(layers, user)
	}
	rows, err := ext.Compose(layers...)
	if err != nil {
		return nil, err
	}
	p.Rows = rows
	if len(rows) == 0 {
		return p, nil
	}
	h, err := ext.Boot(layers...)
	if err != nil {
		return nil, err
	}
	p.Host = h
	return p, nil
}

func init() {
	ext.Define("code/command", func(cfg ext.Config) (ext.Extension, error) {
		var c struct {
			Name string `json:"name"`
			Text string `json:"text"`
		}
		if err := cfg.Decode(&c); err != nil {
			return nil, err
		}
		if c.Text == "" {
			return nil, errors.New("code/command: text is required")
		}
		return ext.Func("code-command", func(r *ext.Registry) error {
			name := c.Name
			if name == "" {
				name = r.Name()
			}
			return r.Command(ext.Command{Name: name, Run: func(context.Context, string) (string, error) {
				return c.Text, nil
			}})
		}), nil
	})
	ext.Define("code/prompt", func(cfg ext.Config) (ext.Extension, error) {
		var c struct {
			Name string `json:"name"`
			Text string `json:"text"`
		}
		if err := cfg.Decode(&c); err != nil {
			return nil, err
		}
		if c.Text == "" {
			return nil, errors.New("code/prompt: text is required")
		}
		return ext.Func("code-prompt", func(r *ext.Registry) error {
			name := c.Name
			if name == "" {
				name = r.Name()
			}
			return r.Prompt(name, c.Text)
		}), nil
	})
}
