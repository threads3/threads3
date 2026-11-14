package runtime

import (
	"context"
	"io"
	"os"
	"sort"
	"time"

	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// Limits of the process inspection API.
const (
	maxProcessList = 50
	maxTailBytes   = 256 << 10
)

// ProcessInfo describes one background process lease of a task.
type ProcessInfo struct {
	ID        string    `json:"id"`
	RunID     string    `json:"run_id"`
	TaskID    string    `json:"task_id"`
	Command   string    `json:"command"`
	PID       int       `json:"pid"`
	Status    string    `json:"status"` // running | exited | killed | lost
	ExitCode  *int      `json:"exit_code,omitempty"`
	StartedAt time.Time `json:"started_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// ProcessOutput is the tail of a process log.
type ProcessOutput struct {
	Text      string `json:"text"`
	Truncated bool   `json:"truncated"`
	Status    string `json:"status"`
}

func infoOf(r store.ResourceRecord) ProcessInfo {
	return ProcessInfo{ID: r.ID, RunID: r.RunID, TaskID: r.TaskID, Command: r.Command, PID: r.PID,
		Status: r.Status, ExitCode: r.ExitCode, StartedAt: r.CreatedAt, UpdatedAt: r.UpdatedAt}
}

// Processes lists the background processes of all runs of a task, newest
// first (at most 50).
func (e *Engine) Processes(ctx context.Context, scope, taskID string) ([]ProcessInfo, error) {
	var out []ProcessInfo
	err := e.readTx(ctx, func(tx store.Tx) error {
		runs, err := tx.Runs().ListByTask(ctx, scope, taskID)
		if err != nil {
			return err
		}
		for _, r := range runs {
			recs, err := tx.Resources().ListByRun(ctx, scope, r.ID, nil)
			if err != nil {
				return err
			}
			for _, rec := range recs {
				if rec.Kind == "process" || rec.Kind == "" {
					out = append(out, infoOf(rec))
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.SliceStable(out, func(i, j int) bool {
		if !out[i].StartedAt.Equal(out[j].StartedAt) {
			return out[i].StartedAt.After(out[j].StartedAt)
		}
		return out[i].ID > out[j].ID
	})
	if len(out) > maxProcessList {
		out = out[:maxProcessList]
	}
	if out == nil {
		out = []ProcessInfo{}
	}
	return out, nil
}

func (e *Engine) processRec(scope, procID string) (store.ResourceRecord, error) {
	if e.procs == nil {
		return store.ResourceRecord{}, schema.Errorf(schema.CodeCapabilityMissing, "background processes need a state directory")
	}
	rec := e.procs.lookup(scope, procID)
	if rec.ID == "" {
		return rec, schema.Errorf(schema.CodeNotFound, "process %q not found", procID)
	}
	return rec, nil
}

// ProcessTail returns the last maxBytes (capped at 256 KiB) of a process's
// log without moving the agent's bash_output read cursor.
func (e *Engine) ProcessTail(ctx context.Context, scope, procID string, maxBytes int) (ProcessOutput, error) {
	rec, err := e.processRec(scope, procID)
	if err != nil {
		return ProcessOutput{}, err
	}
	if maxBytes <= 0 || maxBytes > maxTailBytes {
		maxBytes = maxTailBytes
	}
	out := ProcessOutput{Status: e.procs.statusLine(rec)}
	f, err := os.Open(rec.LogPath)
	if err != nil {
		if os.IsNotExist(err) {
			return out, nil
		}
		return out, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return out, err
	}
	start := st.Size() - int64(maxBytes)
	if start > 0 {
		out.Truncated = true
	} else {
		start = 0
	}
	if _, err := f.Seek(start, io.SeekStart); err != nil {
		return out, err
	}
	data, err := io.ReadAll(io.LimitReader(f, int64(maxBytes)))
	if err != nil {
		return out, err
	}
	if out.Truncated { // do not start in the middle of a UTF-8 sequence
		for len(data) > 0 && data[0]&0xC0 == 0x80 {
			data = data[1:]
		}
	}
	out.Text = string(data)
	return out, nil
}

// KillProcess stops a process on the user's behalf (SIGTERM, then SIGKILL on
// the group) and emits a process.killed event on its run.
func (e *Engine) KillProcess(ctx context.Context, scope, procID string) (string, error) {
	rec, err := e.processRec(scope, procID)
	if err != nil {
		return "", err
	}
	status := e.procs.kill(rec)
	run, rerr := e.readRun(ctx, scope, rec.RunID)
	if rerr == nil {
		e.logTx("emit process.killed", run.ID, e.transact(ctx, func(tx store.Tx) error {
			return e.appendEventTx(tx, &schema.Event{Scope: scope, TaskID: run.TaskID, RunID: run.ID,
				Type: schema.EventProcessKilled,
				Data: eventData(map[string]string{"proc_id": procID, "by": "user"})})
		}))
		e.publishRunEvents(scope, run.ID)
	}
	return status, nil
}

func (e *Engine) readRun(ctx context.Context, scope, runID string) (store.RunRecord, error) {
	var run store.RunRecord
	err := e.readTx(ctx, func(tx store.Tx) error {
		var err error
		run, err = tx.Runs().Get(ctx, scope, runID)
		return err
	})
	return run, err
}

// ModelInfo reports the capabilities of a registered model ("" = default).
func (e *Engine) ModelInfo(name string) (model.Capabilities, bool) {
	m, err := e.resolveModel(name)
	if err != nil {
		return model.Capabilities{}, false
	}
	return m.Capabilities(), true
}

// RunsOfTask lists a task's runs, oldest first.
func (e *Engine) RunsOfTask(ctx context.Context, taskID string) ([]store.RunRecord, error) {
	scope := ScopeOf(ctx)
	var out []store.RunRecord
	err := e.readTx(ctx, func(tx store.Tx) error {
		var err error
		out, err = tx.Runs().ListByTask(ctx, scope, taskID)
		return err
	})
	return out, err
}

// TaskSummary holds the root-run count and newest root run of a task.
type TaskSummary struct {
	Latest store.RunRecord
	Runs   int
}

// SummarizeTasks returns the root-run count and latest root run for each
// taskID in the caller's scope inside a single read transaction.
func (e *Engine) SummarizeTasks(ctx context.Context, taskIDs []string) (map[string]TaskSummary, error) {
	if len(taskIDs) == 0 {
		return nil, nil
	}
	scope := ScopeOf(ctx)
	out := make(map[string]TaskSummary, len(taskIDs))
	err := e.readTx(ctx, func(tx store.Tx) error {
		for _, id := range taskIDs {
			runs, err := tx.Runs().ListByTask(ctx, scope, id)
			if err != nil {
				return err
			}
			var sum TaskSummary
			for _, r := range runs {
				if r.ParentRunID != "" {
					continue
				}
				sum.Latest = r
				sum.Runs++
			}
			if sum.Runs > 0 {
				out[id] = sum
			}
		}
		return nil
	})
	return out, err
}
