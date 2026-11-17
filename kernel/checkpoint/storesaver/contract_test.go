package storesaver_test

import (
	"bytes"
	"testing"

	"github.com/threads3/framework/kernel/checkpoint"
	"github.com/threads3/framework/kernel/checkpoint/checkpointtest"
	"github.com/threads3/framework/kernel/checkpoint/storesaver"
)

func TestContract(t *testing.T) { checkpointtest.Run(t, storesaver.New(openStore(t), "contract")) }

// Encrypted keeps every capability of a storesaver (the engine's saver
// with a CheckpointKey), one-transaction steps included.
func TestEncryptedContract(t *testing.T) {
	s, err := checkpoint.Encrypted(storesaver.New(openStore(t), "contract"), bytes.Repeat([]byte{5}, 32))
	if err != nil {
		t.Fatal(err)
	}
	_, c := s.(checkpoint.Committer)
	_, l := s.(checkpoint.Locker)
	_, p := s.(checkpoint.Pruner)
	_, sc := s.(checkpoint.StepCommitter)
	if !c || !l || !p || !sc {
		t.Fatalf("capabilities: committer %v locker %v pruner %v steps %v", c, l, p, sc)
	}
	checkpointtest.Run(t, s)
}
