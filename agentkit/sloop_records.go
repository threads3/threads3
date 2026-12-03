package agentkit

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"

	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/session"
)

// Session-loop records (WithSessionStore). The thread's conversation is
// the session's Message entries (a RemoveAll is an empty Compaction);
// these entries hold the rest: the scheduler's steps and the outcomes of
// their tasks, so a thread resumes from the log alone.

// wireWrite is a channel write as recorded.
type wireWrite struct {
	Channel string          `json:"channel"`
	Value   json.RawMessage `json:"value"`
}

// taskSpec is a scheduled task: a node and its overlay writes (a Send).
type taskSpec struct {
	ID     string      `json:"id"`
	Node   string      `json:"node"`
	Writes []wireWrite `json:"writes,omitempty"`
}

// commitRec closes a step: the tasks that ran (in order) and the next
// step's tasks. Input commits carry new input's non-message writes.
type commitRec struct {
	Step   int         `json:"step"`
	Tasks  []string    `json:"tasks,omitempty"`
	Next   []taskSpec  `json:"next,omitempty"`
	Input  bool        `json:"input,omitempty"`
	Writes []wireWrite `json:"writes,omitempty"`
}

// resultRec is a finished task: its non-message writes, its routing, and
// the Message entries (appended with it) holding its message writes.
// Denied/Replaced are the commit metadata a later invocation cannot
// re-derive (the commit observer reconstructs commits from the log).
type resultRec struct {
	Task     string      `json:"task"`
	Node     string      `json:"node"`
	Writes   []wireWrite `json:"writes,omitempty"`
	Goto     []string    `json:"goto,omitempty"`
	Sends    []taskSpec  `json:"sends,omitempty"`
	Messages []string    `json:"messages,omitempty"`
	Denied   bool        `json:"denied,omitempty"`
	Replaced bool        `json:"replaced,omitempty"`
}

// pauseRec is a task stopped at an Interrupt (Key set: InterruptFor).
type pauseRec struct {
	Task  string          `json:"task"`
	Node  string          `json:"node"`
	Index int             `json:"index"`
	Key   string          `json:"key,omitempty"`
	Value json.RawMessage `json:"value,omitempty"`
}

// resumeRec answers a pause (Key set: a keyed one).
type resumeRec struct {
	Task  string          `json:"task"`
	Key   string          `json:"key,omitempty"`
	Value json.RawMessage `json:"value"`
}

// journalRec is a journaled sub-step of a task (kernel.Journal).
type journalRec struct {
	Task  string          `json:"task"`
	Key   string          `json:"key"`
	Value json.RawMessage `json:"value"`
}

// effectRec marks a side effect a task began (kernel.BeginEffect), or
// abandoned after a known failure.
type effectRec struct {
	Task      string          `json:"task"`
	Info      json.RawMessage `json:"info,omitempty"`
	Abandoned bool            `json:"abandoned,omitempty"`
}

// snapRec is a recovery shortcut appended in the same batch as the
// commit it follows (so a torn append can lose the snapshot but never
// keep it without its commit): the open turn and every non-message
// channel value after that commit. Values are plain replacements, not
// reducer writes. Messages stay out — the immutable entries the view
// needs anyway.
type snapRec struct {
	Turn  string      `json:"turn,omitempty"`
	State []wireWrite `json:"state,omitempty"`
}

// reconcileRec is the verdict on an effect whose outcome is unknown.
type reconcileRec struct {
	Task string `json:"task"`
	kernel.Reconcile
}

// hostRec claims the entries of a host append (AppendHost): the host's
// writes outside a run — virtual exchanges, compactions, handoff edits —
// are intentional, not the torn half of a worker batch. The record rides
// last in its batch exactly like a result, so recovery applies one rule
// to both: entries no result AND no host record claims are torn and get
// hidden. Ids must reference entries of the same batch.
type hostRec struct {
	Entries []string `json:"entries"`
}

var errNoTask = errors.New("no task")

func needTask(t string) error {
	if t == "" {
		return errNoTask
	}
	return nil
}

var (
	recCommit    = session.Register[commitRec]("agentkit.commit", nil)
	recResult    = session.Register("agentkit.result", func(r resultRec) error { return needTask(r.Task) })
	recPause     = session.Register("agentkit.pause", func(r pauseRec) error { return needTask(r.Task) })
	recResume    = session.Register("agentkit.resume", func(r resumeRec) error { return needTask(r.Task) })
	recJournal   = session.Register("agentkit.journal", func(r journalRec) error { return needTask(r.Task) })
	recEffect    = session.Register("agentkit.effect", func(r effectRec) error { return needTask(r.Task) })
	recReconcile = session.Register("agentkit.reconcile", func(r reconcileRec) error { return needTask(r.Task) })
	recSnap      = session.Register[snapRec]("agentkit.snapshot", nil)
	recHost      = session.Register("agentkit.host", func(r hostRec) error {
		if len(r.Entries) == 0 {
			return errors.New("agentkit: host record claims no entries")
		}
		return nil
	})
)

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
