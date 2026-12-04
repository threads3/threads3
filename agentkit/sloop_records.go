package agentkit

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/log"
)

type wireWrite struct {
	Channel string          `json:"channel"`
	Value   json.RawMessage `json:"value"`
}

// hostRec claims the entries of a host append (AppendHost): host writes
// outside a run are intentional, not the torn half of a worker batch.
type hostRec struct {
	Entries []string `json:"entries"`
}

// commitRec marks one committed scheduler superstep. Its entry id is the
// identity commit observers use for idempotent projection cursors.
type commitRec struct {
	Tasks []string `json:"tasks"`
}

var recCommit = log.Register("agentkit.commit", func(r commitRec) error {
	if len(r.Tasks) == 0 {
		return fmt.Errorf("agentkit: commit record with no tasks")
	}
	return nil
})

var recHost = log.Register("agentkit.host", func(r hostRec) error {
	if len(r.Entries) == 0 {
		return fmt.Errorf("agentkit: host record with no entries")
	}
	return nil
})

func toWire(ws []kernel.Write) []wireWrite {
	out := make([]wireWrite, len(ws))
	for i, w := range ws {
		out[i] = wireWrite{Channel: w.Channel, Value: w.Value}
	}
	return out
}

func fromWire(ws []wireWrite) []kernel.Write {
	out := make([]kernel.Write, len(ws))
	for i, w := range ws {
		out[i] = kernel.Write{Channel: w.Channel, Value: w.Value}
	}
	return out
}

func entryID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return "e" + hex.EncodeToString(b[:])
}
