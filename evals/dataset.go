package evals

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
)

// Dataset is a versionable set of evaluation cases.
type Dataset struct {
	Cases []Case `json:"cases"`
}

// Case is one evaluation input and its expectations.
type Case struct {
	ID       string      `json:"id"`
	Input    string      `json:"input"`
	Expected Expectation `json:"expected"`
	Labels   []string    `json:"labels,omitempty"`
	Tags     []string    `json:"tags,omitempty"`
}

// Expectation describes the desired outcome. Empty fields are ignored by
// the corresponding evaluators.
type Expectation struct {
	Text       string          `json:"text,omitempty"`
	Tools      []string        `json:"tools,omitempty"`
	JSONSchema json.RawMessage `json:"json_schema,omitempty"`
}

// LoadDataset reads a JSONL dataset: one Case object per line. Blank lines
// and lines starting with # are ignored.
func LoadDataset(path string) (Dataset, error) {
	f, err := os.Open(path)
	if err != nil {
		return Dataset{}, err
	}
	defer f.Close()
	return ReadDataset(f)
}

// ReadDataset reads a JSONL dataset.
func ReadDataset(r io.Reader) (Dataset, error) {
	var out Dataset
	seen := map[string]bool{}
	s := bufio.NewScanner(r)
	s.Buffer(make([]byte, 64*1024), 16<<20)
	line := 0
	for s.Scan() {
		line++
		text := strings.TrimSpace(s.Text())
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		var c Case
		if err := json.Unmarshal([]byte(text), &c); err != nil {
			return Dataset{}, fmt.Errorf("dataset line %d: %w", line, err)
		}
		if err := c.Validate(); err != nil {
			return Dataset{}, fmt.Errorf("dataset line %d: %w", line, err)
		}
		if seen[c.ID] {
			return Dataset{}, fmt.Errorf("dataset line %d: duplicate case id %q", line, c.ID)
		}
		seen[c.ID] = true
		out.Cases = append(out.Cases, c)
	}
	if err := s.Err(); err != nil {
		return Dataset{}, err
	}
	if len(out.Cases) == 0 {
		return Dataset{}, errors.New("dataset has no cases")
	}
	return out, nil
}

// Validate checks required fields and basic consistency.
func (c Case) Validate() error {
	if strings.TrimSpace(c.ID) == "" {
		return errors.New("case id is empty")
	}
	if strings.ContainsAny(c.ID, "\r\n") {
		return errors.New("case id contains a newline")
	}
	if strings.TrimSpace(c.Input) == "" {
		return errors.New("case input is empty")
	}
	if len(c.Expected.JSONSchema) != 0 {
		if !json.Valid(c.Expected.JSONSchema) {
			return errors.New("expected json_schema is invalid JSON")
		}
		if _, err := compileEvalSchema(c.Expected.JSONSchema); err != nil {
			return fmt.Errorf("expected json_schema does not compile: %w", err)
		}
	}
	return nil
}

// WriteDataset writes ds as canonical JSONL.
func WriteDataset(w io.Writer, ds Dataset) error {
	if len(ds.Cases) == 0 {
		return errors.New("dataset has no cases")
	}
	seen := map[string]bool{}
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	for _, c := range ds.Cases {
		if err := c.Validate(); err != nil {
			return err
		}
		if seen[c.ID] {
			return fmt.Errorf("duplicate case id %q", c.ID)
		}
		seen[c.ID] = true
		if err := enc.Encode(c); err != nil {
			return err
		}
	}
	return nil
}

// SaveDataset writes ds to path. Invalid datasets are rejected before the
// existing file is replaced.
func SaveDataset(path string, ds Dataset) error {
	var buf bytes.Buffer
	if err := WriteDataset(&buf, ds); err != nil {
		return err
	}
	return os.WriteFile(path, buf.Bytes(), 0o600)
}

// AppendCase appends one case to a JSONL dataset, creating the file.
func AppendCase(path string, c Case) error {
	if err := c.Validate(); err != nil {
		return err
	}
	unlock, err := lockDataset(path)
	if err != nil {
		return err
	}
	defer unlock()
	if existing, err := LoadDataset(path); err == nil {
		for _, old := range existing.Cases {
			if old.ID == c.ID {
				return fmt.Errorf("duplicate case id %q", c.ID)
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	err = prepareDatasetAppend(f)
	if err == nil {
		enc := json.NewEncoder(f)
		enc.SetEscapeHTML(false)
		err = enc.Encode(c)
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	return err
}

func lockDataset(path string) (func(), error) {
	lockPath := path + ".lock"
	deadline := time.Now().Add(5 * time.Second)
	for {
		f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err == nil {
			_ = f.Close()
			return func() { _ = os.Remove(lockPath) }, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return nil, err
		}
		if st, statErr := os.Stat(lockPath); statErr == nil && time.Since(st.ModTime()) > time.Minute {
			if removeErr := os.Remove(lockPath); removeErr != nil {
				return nil, fmt.Errorf("evals: remove stale dataset lock: %w", removeErr)
			}
			continue
		}
		if time.Now().After(deadline) {
			return nil, errors.New("evals: dataset lock timeout")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func prepareDatasetAppend(f *os.File) error {
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if st.Size() != 0 {
		last := []byte{0}
		if _, err := f.ReadAt(last, st.Size()-1); err != nil {
			return err
		}
		if last[0] != '\n' {
			if _, err := f.WriteAt([]byte{'\n'}, st.Size()); err != nil {
				return err
			}
		}
	}
	_, err = f.Seek(0, io.SeekEnd)
	return err
}
