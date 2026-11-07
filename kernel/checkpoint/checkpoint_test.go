package checkpoint_test

import (
	"path/filepath"
	"testing"

	"github.com/threads3/framework/kernel/checkpoint"
	"github.com/threads3/framework/kernel/checkpoint/checkpointtest"
	"github.com/threads3/framework/kernel/checkpoint/sqlite"
)

func TestMemory(t *testing.T) { checkpointtest.Run(t, checkpoint.NewMemory()) }

func TestSQLite(t *testing.T) {
	s, err := sqlite.Open(filepath.Join(t.TempDir(), "sub", "ckpt.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	checkpointtest.Run(t, s)
}
