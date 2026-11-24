package checkpoint_test

import (
	"testing"

	"github.com/threads3/threads3/kernel/checkpoint"
	"github.com/threads3/threads3/kernel/checkpoint/checkpointtest"
)

func TestMemory(t *testing.T) { checkpointtest.Run(t, checkpoint.NewMemory()) }
