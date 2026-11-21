package modelio

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/threads3/threads3/model"
)

func TestSaveGetPrune(t *testing.T) {
	dir := t.TempDir()
	s := Open(dir, 48*time.Hour)
	now := time.Date(2026, 10, 28, 12, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return now }
	sum, err := s.Save("run_abc", "p/m", []model.Attempt{{Request: "q", Response: "a", Status: 200}})
	if err != nil || sum.Status != 200 {
		t.Fatal(sum, err)
	}
	if fi, _ := os.Stat(filepath.Join(dir, "2026-10-28", sum.ID+".json")); fi == nil || fi.Mode().Perm() != 0o600 {
		t.Fatal("record must be a 0600 file under its day")
	}
	if ex, err := s.Get("run_abc", sum.ID); err != nil || ex.Attempts[0].Response != "a" {
		t.Fatal(ex, err)
	}
	for _, bad := range []string{"../x", "run_abc.../x", "run_other." + sum.ID} {
		if _, err := s.Get("run_abc", bad); err == nil {
			t.Fatalf("%q accepted", bad)
		}
	}
	if _, err := s.Save("../evil", "m", nil); err == nil {
		t.Fatal("bad run id accepted")
	}
	now = now.Add(72 * time.Hour)
	s.Prune()
	if _, err := s.Get("run_abc", sum.ID); err == nil {
		t.Fatal("pruned record still readable")
	}
}

func TestStartPrunerStops(t *testing.T) {
	dir := t.TempDir()
	s := Open(dir, 24*time.Hour)
	now := time.Date(2026, 10, 28, 12, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return now }
	sum, err := s.Save("run_abc", "p/m", []model.Attempt{{Request: "q", Response: "a", Status: 200}})
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(48 * time.Hour)
	stop := s.StartPruner(5 * time.Millisecond)
	if _, err := s.Get("run_abc", sum.ID); err == nil {
		stop()
		t.Fatal("StartPruner did not prune immediately")
	}
	stop()
	stop() // idempotent
}
