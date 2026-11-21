// Package modelio keeps the raw provider exchanges of model calls (the
// exact request body sent and the response — a stream stored as the
// complete response assembled from it unless Store.KeepRawStream) for
// debugging.
// Records live under <dir>/<yyyy-mm-dd>/<id>.json (0600) and are pruned
// by day; ids are "<run id>.<n>" so a record is always tied to its run.
package modelio

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// Exchange is one model call: the model that served it and every HTTP
// attempt (retries included).
type Exchange struct {
	ID        string          `json:"id"`
	RunID     string          `json:"run_id"`
	Model     string          `json:"model"`
	CreatedAt time.Time       `json:"created_at"`
	Attempts  []model.Attempt `json:"attempts"`
}

// Summary is the event payload (schema.EventModelIO) announcing a record.
type Summary struct {
	ID            string `json:"id"`
	Kind          string `json:"kind"`           // turn | graph | compact | wrapup
	Node          string `json:"node,omitempty"` // graph node id
	Model         string `json:"model"`
	Attempts      int    `json:"attempts"`
	RequestBytes  int    `json:"request_bytes"`
	ResponseBytes int    `json:"response_bytes"`
	Status        int    `json:"status,omitempty"`
	Error         string `json:"error,omitempty"`
}

// Store is the on-disk record store.
type Store struct {
	// KeepRawStream keeps streamed responses as recorded. By default a
	// stream is stored as the complete response Assemble rebuilds from it
	// (a fraction of the size); failed, cut or unparsable streams are
	// always kept raw.
	KeepRawStream bool

	dir       string
	retention time.Duration
	seq       atomic.Int64
	now       func() time.Time
}

// Open returns a store under dir keeping records for retention (<= 0:
// 7 days).
func Open(dir string, retention time.Duration) *Store {
	if retention <= 0 {
		retention = 7 * 24 * time.Hour
	}
	return &Store{dir: dir, retention: retention, now: time.Now}
}

var idRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,96}\.[0-9a-z]{1,24}$`)

// Save writes ex (assigning its id) and returns the summary.
func (s *Store) Save(runID, modelName string, attempts []model.Attempt) (Summary, error) {
	now := s.now().UTC()
	id := fmt.Sprintf("%s.%s", runID, strings.ToLower(fmt.Sprintf("%x%x", now.UnixNano(), s.seq.Add(1))))
	if !idRe.MatchString(id) {
		return Summary{}, fmt.Errorf("modelio: bad run id %q", runID)
	}
	if !s.KeepRawStream {
		attempts = assembleStreams(attempts)
	}
	ex := Exchange{ID: id, RunID: runID, Model: modelName, CreatedAt: now, Attempts: attempts}
	b, err := json.Marshal(ex)
	if err != nil {
		return Summary{}, err
	}
	day := filepath.Join(s.dir, now.Format("2006-01-02"))
	if err := os.MkdirAll(day, 0o700); err != nil {
		return Summary{}, err
	}
	tmp := filepath.Join(day, id+".tmp")
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return Summary{}, err
	}
	if err := os.Rename(tmp, filepath.Join(day, id+".json")); err != nil {
		return Summary{}, err
	}
	sum := Summary{ID: id, Model: modelName, Attempts: len(attempts)}
	if n := len(attempts); n > 0 {
		last := attempts[n-1]
		sum.RequestBytes, sum.ResponseBytes, sum.Status, sum.Error = last.RequestBytes, last.ResponseBytes, last.Status, last.Error
	}
	return sum, nil
}

// assembleStreams replaces each successful, complete streamed response by
// the response assembled from it (attempts is not modified).
func assembleStreams(attempts []model.Attempt) []model.Attempt {
	out := make([]model.Attempt, len(attempts))
	copy(out, attempts)
	for i := range out {
		a := &out[i]
		if a.Error != "" || a.ResponseTruncated || a.Status < 200 || a.Status > 299 {
			continue
		}
		if full, n, ok := Assemble(a.Response); ok {
			a.Response, a.StreamChunks, a.StreamDropped = string(full), n, true
		}
	}
	return out
}

// Get reads a record of runID; ids of other runs are not found.
func (s *Store) Get(runID, id string) (*Exchange, error) {
	if !idRe.MatchString(id) || !strings.HasPrefix(id, runID+".") {
		return nil, schema.Errorf(schema.CodeNotFound, "model io record %q not found", id)
	}
	days, _ := filepath.Glob(filepath.Join(s.dir, "*", id+".json"))
	for _, p := range days {
		b, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		var ex Exchange
		if json.Unmarshal(b, &ex) == nil && ex.RunID == runID {
			return &ex, nil
		}
	}
	return nil, schema.Errorf(schema.CodeNotFound, "model io record %q not found (records are kept %s)", id, s.retention)
}

// Prune removes day directories older than the retention.
func (s *Store) Prune() {
	cut := s.now().UTC().Add(-s.retention).Format("2006-01-02")
	ents, _ := os.ReadDir(s.dir)
	for _, e := range ents {
		if e.IsDir() && len(e.Name()) == 10 && e.Name() < cut {
			_ = os.RemoveAll(filepath.Join(s.dir, e.Name()))
		}
	}
}

// StartPruner runs Prune immediately and then every interval (<= 0: 1h)
// in a background goroutine. Calling the returned stop function is
// idempotent and waits for the goroutine to exit.
func (s *Store) StartPruner(interval time.Duration) (stop func()) {
	if interval <= 0 {
		interval = time.Hour
	}
	s.Prune()
	done := make(chan struct{})
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				s.Prune()
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() { close(done) })
		<-exited
	}
}
