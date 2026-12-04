// Package migrate contains the implementation of the threads3 migration
// command. It is internal because the checkpoint formats it reads are a
// migration bridge, not a stable framework API.
package migrate

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/threads3/threads3/flow"
	"github.com/threads3/threads3/kernel/checkpoint"
	"github.com/threads3/threads3/log"
)

// JSONLReport summarizes a session-log format migration.
type JSONLReport struct {
	Logs     int
	Migrated []string
}

// MigrateJSONL opens every JSONL thread log under dir for writing, which
// publishes old format generations at the current format. Re-running it is
// a no-op.
func MigrateJSONL(ctx context.Context, dir string) (JSONLReport, error) {
	st := log.NewJSONL(dir)
	infos, err := st.List(ctx)
	if err != nil {
		return JSONLReport{}, err
	}
	res := JSONLReport{Logs: len(infos)}
	for _, info := range infos {
		id := info.Header.ID
		old := hasGeneration(dir, id, 1) && !hasGeneration(dir, id, log.Version)
		h, err := st.Open(ctx, id, log.ReadWrite)
		if err != nil {
			return res, fmt.Errorf("open log %s: %w", id, err)
		}
		if err := h.Close(); err != nil {
			return res, fmt.Errorf("close log %s: %w", id, err)
		}
		if old && hasGeneration(dir, id, log.Version) {
			res.Migrated = append(res.Migrated, id)
		}
	}
	return res, nil
}

func hasGeneration(dir, id string, version int) bool {
	_, err := os.Stat(filepath.Join(dir, id, fmt.Sprintf("session.v%d.jsonl", version)))
	return err == nil
}

// CheckpointOptions configures checkpoint migration.
type CheckpointOptions struct {
	// Threads limits migration to these kernel thread ids (empty = all;
	// the saver must implement checkpoint.ThreadLister).
	Threads []string
	// InFlight also migrates threads with pending tasks or records. Their
	// latest state is carried over, but unfinished kernel task outcomes are
	// not; those tasks may run again in flow.
	InFlight bool
}

// ThreadReport is the migration outcome of one kernel thread.
type ThreadReport struct {
	Thread string
	Target string
	Status string // migrated, already, skipped
	Reason string
}

// CheckpointReport summarizes checkpoint migration.
type CheckpointReport struct {
	Threads []ThreadReport
}

func (r *CheckpointReport) add(rep ThreadReport) { r.Threads = append(r.Threads, rep) }

// MigrateCheckpoints copies the latest resolved state of kernel checkpoint
// threads into flow thread logs. Only the latest state (and, with InFlight,
// the pending node list) is migrated; checkpoint history, time travel,
// interrupt answers, journals and unfinished task outcomes are not.
func MigrateCheckpoints(ctx context.Context, saver checkpoint.Saver, dst log.Store, opts CheckpointOptions) (CheckpointReport, error) {
	var out CheckpointReport
	if saver == nil || dst == nil {
		return out, errors.New("migrate: nil checkpoint saver or log store")
	}
	threads := slices.Clone(opts.Threads)
	if len(threads) == 0 {
		lister, ok := saver.(checkpoint.ThreadLister)
		if !ok {
			return out, errors.New("migrate: checkpoint saver cannot list threads; pass explicit thread ids")
		}
		var err error
		threads, err = lister.Threads(ctx, 0)
		if err != nil {
			return out, err
		}
	}
	for _, thread := range threads {
		rep := ThreadReport{Thread: thread, Target: LogThreadID(thread)}
		err := migrateCheckpointThread(ctx, saver, dst, thread, rep.Target, opts.InFlight)
		switch {
		case err == nil:
			rep.Status = "migrated"
		case errors.Is(err, errAlreadyMigrated):
			rep.Status = "already"
		case errors.Is(err, errSkippedInFlight), errors.Is(err, errSkippedDeferred), errors.Is(err, errSkippedSubgraph), errors.Is(err, errSkippedRecords), errors.Is(err, errSkippedEncrypted):
			rep.Status, rep.Reason = "skipped", err.Error()
		default:
			return out, fmt.Errorf("migrate thread %s: %w", thread, err)
		}
		out.add(rep)
	}
	return out, nil
}

var (
	errAlreadyMigrated  = errors.New("already migrated")
	errSkippedInFlight  = errors.New("thread has pending checkpoint work")
	errSkippedDeferred  = errors.New("thread has deferred checkpoint tasks")
	errSkippedSubgraph  = errors.New("kernel subgraph thread")
	errSkippedRecords   = errors.New("checkpoint records have no pending task")
	errSkippedEncrypted = errors.New("checkpoint values are encrypted; pass a checkpoint.Encrypted saver with the key")
)

func migrateCheckpointThread(ctx context.Context, saver checkpoint.Saver, dst log.Store, thread, target string, inFlight bool) error {
	if strings.Contains(thread, "|") {
		return fmt.Errorf("%w; flow does not implement subgraphs in M5", errSkippedSubgraph)
	}
	cp, err := saver.Get(ctx, thread, "")
	if err != nil {
		return err
	}
	recs, err := saver.Records(ctx, thread, cp.ID)
	if err != nil {
		return err
	}
	pending := len(cp.Next) != 0 || len(recs) != 0
	if pending && !inFlight {
		return fmt.Errorf("%w (%d next tasks, %d records); rerun with in-flight migration enabled if re-running unfinished tasks is acceptable", errSkippedInFlight, len(cp.Next), len(recs))
	}
	if len(cp.Next) == 0 && len(recs) != 0 {
		return fmt.Errorf("%w (probably a static interrupt, which flow does not implement in M5)", errSkippedRecords)
	}
	values, err := ResolveCheckpoint(ctx, saver, cp)
	if err != nil {
		return err
	}
	var tasks []seedTask
	if pending {
		for _, task := range cp.Next {
			if task.Deferred {
				return fmt.Errorf("%w; flow does not implement deferred nodes in M5", errSkippedDeferred)
			}
			st := seedTask{Node: task.Node}
			for _, w := range task.Writes {
				st.Overlay = append(st.Overlay, flow.Write{Channel: w.Channel, Value: clone(w.Value)})
			}
			tasks = append(tasks, st)
		}
	}
	created, err := SeedFlowThread(ctx, dst, target, thread, values, tasks)
	if err != nil {
		return err
	}
	if !created {
		return errAlreadyMigrated
	}
	return nil
}

// ResolveCheckpoint reconstructs a checkpoint's full channel values,
// following delta checkpoint base chains.
func ResolveCheckpoint(ctx context.Context, saver checkpoint.Saver, cp *checkpoint.Checkpoint) (map[string]json.RawMessage, error) {
	return resolveCheckpoint(ctx, saver, cp, map[string]map[string]json.RawMessage{})
}

func checkpointEncrypted(cp *checkpoint.Checkpoint) bool {
	total, encrypted := 0, 0
	scan := func(v json.RawMessage) {
		if len(v) == 0 {
			return
		}
		total++
		if encryptedValue(v) {
			encrypted++
		}
	}
	for _, v := range cp.Values {
		scan(v)
	}
	for _, v := range cp.Appended {
		scan(v)
	}
	for _, task := range cp.Next {
		for _, w := range task.Writes {
			scan(w.Value)
		}
	}
	return total != 0 && total == encrypted
}

func encryptedValue(raw json.RawMessage) bool {
	var s string
	if json.Unmarshal(raw, &s) != nil {
		return false
	}
	var encoded string
	switch {
	case strings.HasPrefix(s, "enc:v1:"):
		encoded = strings.TrimPrefix(s, "enc:v1:")
	case strings.HasPrefix(s, "enc:v2:"):
		encoded = strings.TrimPrefix(s, "enc:v2:")
	default:
		return false
	}
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	return err == nil && len(decoded) >= 28
}

func resolveCheckpoint(ctx context.Context, saver checkpoint.Saver, cp *checkpoint.Checkpoint, cache map[string]map[string]json.RawMessage) (map[string]json.RawMessage, error) {
	if checkpointEncrypted(cp) {
		return nil, errSkippedEncrypted
	}
	if values, ok := cache[cp.ID]; ok {
		return values, nil
	}
	out := make(map[string]json.RawMessage, len(cp.Values)+len(cp.Same)+len(cp.Appended))
	if cp.Base != "" {
		base, err := saver.Get(ctx, cp.ThreadID, cp.Base)
		if err != nil {
			return nil, fmt.Errorf("checkpoint %s base %s: %w", cp.ID, cp.Base, err)
		}
		baseValues, err := resolveCheckpoint(ctx, saver, base, cache)
		if err != nil {
			return nil, err
		}
		for _, name := range cp.Same {
			if v, ok := baseValues[name]; ok {
				out[name] = clone(v)
			}
		}
		for name, items := range cp.Appended {
			if old, ok := baseValues[name]; ok {
				if joined, ok := appendArrays(old, items); ok {
					out[name] = joined
					continue
				}
			}
			out[name] = clone(items)
		}
	}
	for name, v := range cp.Values {
		out[name] = clone(v)
	}
	cache[cp.ID] = out
	return out, nil
}

func appendArrays(old, items json.RawMessage) (json.RawMessage, bool) {
	var a, b []json.RawMessage
	if json.Unmarshal(old, &a) != nil || json.Unmarshal(items, &b) != nil {
		return nil, false
	}
	a = append(a, b...)
	raw, err := json.Marshal(a)
	return raw, err == nil
}

func clone(raw json.RawMessage) json.RawMessage {
	if raw == nil {
		return nil
	}
	return append(json.RawMessage(nil), raw...)
}

var validLogID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// LogThreadID maps a kernel thread id to a deterministic log-safe id.
func LogThreadID(thread string) string {
	if validLogID.MatchString(thread) {
		return thread
	}
	sum := sha256.Sum256([]byte(thread))
	return "k-" + hex.EncodeToString(sum[:])[:48]
}

type seedTask struct {
	Node    string       `json:"node"`
	Overlay []flow.Write `json:"overlay,omitempty"`
}

type seedOutcome struct {
	Writes  []flow.Write               `json:"writes"`
	Values  map[string]json.RawMessage `json:"values"`
	Seeded  bool                       `json:"seeded"`
	Source  string                     `json:"source,omitempty"`
	Pending []seedTask                 `json:"pending,omitempty"`
}

const flowInputStepKey = "input#1"

// SeedFlowThread creates (or verifies, when re-run) the flow input step
// carrying a migrated checkpoint state. It returns false when the identical
// seed already exists.
func SeedFlowThread(ctx context.Context, dst log.Store, target, source string, values map[string]json.RawMessage, pending []seedTask) (bool, error) {
	if values == nil {
		values = map[string]json.RawMessage{}
	}
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	writes := make([]flow.Write, 0, len(keys))
	copied := make(map[string]json.RawMessage, len(values))
	for _, k := range keys {
		v := clone(values[k])
		copied[k] = v
		writes = append(writes, flow.Write{Channel: k, Value: clone(v)})
	}
	seed := seedOutcome{Writes: writes, Values: copied, Seeded: true, Source: source, Pending: pending}
	raw, err := json.Marshal(seed)
	if err != nil {
		return false, err
	}
	entry, err := log.Step.New(log.StepData{Key: flowInputStepKey, Result: raw})
	if err != nil {
		return false, err
	}
	meta := map[string]string{"threads3.migration/source": "kernel-checkpoint", "threads3.migration/thread": source}
	h, err := dst.Create(ctx, log.Header{ID: target, Meta: meta})
	if err == nil {
		defer h.Close()
		if _, err := h.Append(ctx, entry); err != nil {
			return false, err
		}
		return true, h.Flush(ctx)
	}
	if !errors.Is(err, log.ErrExists) {
		return false, err
	}
	entries, err := func() ([]log.Entry, error) {
		h, err := dst.Open(ctx, target, log.ReadOnly)
		if err != nil {
			return nil, err
		}
		defer h.Close()
		return log.All(ctx, h)
	}()
	if err != nil {
		return false, err
	}
	if len(entries) == 0 {
		info, statErr := dst.Stat(ctx, target)
		if statErr != nil {
			return false, statErr
		}
		if info.Header.Meta["threads3.migration/source"] != meta["threads3.migration/source"] || info.Header.Meta["threads3.migration/thread"] != source {
			return false, errors.New("empty target log was not created by this migration")
		}
		wh, err := dst.Open(ctx, target, log.ReadWrite)
		if err != nil {
			return false, err
		}
		defer wh.Close()
		if _, err := wh.Append(ctx, entry); err != nil {
			return false, err
		}
		return true, wh.Flush(ctx)
	}
	for _, e := range entries {
		if !log.Step.Is(e) {
			continue
		}
		var sd log.StepData
		if err := json.Unmarshal(e.Data, &sd); err != nil {
			continue
		}
		if sd.Key != flowInputStepKey {
			continue
		}
		if bytes.Equal(sd.Result, raw) {
			return false, nil
		}
		return false, fmt.Errorf("target flow thread has a different input seed")
	}
	return false, errors.New("target flow thread already has execution entries")
}

// DescribeThreads formats one report per line for the CLI.
func DescribeThreads(rep CheckpointReport) string {
	var b strings.Builder
	for _, t := range rep.Threads {
		fmt.Fprintf(&b, "%s: %s", t.Thread, t.Status)
		if t.Target != t.Thread {
			fmt.Fprintf(&b, " as %s", t.Target)
		}
		if t.Reason != "" {
			fmt.Fprintf(&b, " (%s)", t.Reason)
		}
		b.WriteByte('\n')
	}
	return b.String()
}
