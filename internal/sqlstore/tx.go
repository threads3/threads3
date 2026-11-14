package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// --- tasks ----------------------------------------------------------------

type taskTx struct{ *sqlTx }

func (t taskTx) Get(ctx context.Context, scope, id string) (store.TaskRecord, error) {
	var r store.TaskRecord
	var created, updated string
	err := t.q.QueryRowContext(ctx,
		`SELECT scope, id, dispatch_policy, queue_seq, created_at, updated_at
		 FROM tasks WHERE scope = ? AND id = ?`, scope, id).
		Scan(&r.Scope, &r.ID, &r.DispatchPolicy, &r.QueueSeq, &created, &updated)
	if err != nil {
		return r, mapErr(err, "task "+id)
	}
	r.CreatedAt, r.UpdatedAt = ptime(created), ptime(updated)
	return r, nil
}

func (t taskTx) Ensure(ctx context.Context, scope, id string) (store.TaskRecord, error) {
	r, err := t.Get(ctx, scope, id)
	if err == nil {
		return r, nil
	}
	if schema.CodeOf(err) != schema.CodeNotFound {
		return r, err
	}
	seq, err := t.NextQueueSeq(ctx, scope)
	if err != nil {
		return r, err
	}
	now := tstr(time.Now())
	if _, err := t.q.ExecContext(ctx,
		`INSERT INTO tasks (scope, id, dispatch_policy, queue_seq, created_at, updated_at)
		 VALUES (?, ?, ?, ?, ?, ?)`,
		scope, id, store.DispatchActive, seq, now, now); err != nil {
		if t.d.IsConstraint(err) {
			return t.Get(ctx, scope, id)
		}
		return r, err
	}
	return t.Get(ctx, scope, id)
}

func (t taskTx) SetDispatchPolicy(ctx context.Context, scope, id, policy string) error {
	res, err := t.q.ExecContext(ctx,
		`UPDATE tasks SET dispatch_policy = ?, updated_at = ? WHERE scope = ? AND id = ?`,
		policy, tstr(time.Now()), scope, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return notFound("task " + id)
	}
	return nil
}

func (t taskTx) NextQueueSeq(ctx context.Context, scope string) (int64, error) {
	var v int64
	err := t.q.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(queue_seq), 0) + 1 FROM tasks WHERE scope = ?`, scope).Scan(&v)
	return v, err
}

// --- runs -----------------------------------------------------------------

type runTx struct{ *sqlTx }

const runCols = `scope, id, task_id, previous_run_id, parent_run_id,
	parent_call_id, status, wait_reason, version,
	owner_epoch, turn, definition_json, definition_digest, usage_json,
	active_time_ns, result, error_code, error_message, cancel_requested,
	context_start_seq, created_at, updated_at, finished_at, output_json, principal`

func (t runTx) scan(row interface{ Scan(...any) error }) (store.RunRecord, error) {
	var r store.RunRecord
	var defJSON, usageJSON string
	var errCode, errMsg string
	var cancel int
	var activeNs int64
	var created, updated string
	var finished, outJSON *string
	err := row.Scan(&r.Scope, &r.ID, &r.TaskID, &r.PreviousRunID,
		&r.ParentRunID, &r.ParentCallID, &r.Status,
		&r.WaitReason, &r.Version, &r.OwnerEpoch, &r.Turn,
		&defJSON, &r.DefinitionDigest, &usageJSON, &activeNs,
		&r.Result, &errCode, &errMsg, &cancel, &r.ContextStartSeq,
		&created, &updated, &finished, &outJSON, &r.Principal)
	if err != nil {
		return r, err
	}
	if err := errors.Join(junmarshal(defJSON, &r.Definition), junmarshal(usageJSON, &r.Usage)); err != nil {
		return r, err
	}
	if errCode != "" {
		r.Error = &store.ErrorInfo{Code: schema.Code(errCode), Message: errMsg}
	}
	r.CancelRequested = cancel != 0
	r.ActiveTime = time.Duration(activeNs)
	r.CreatedAt, r.UpdatedAt = ptime(created), ptime(updated)
	r.FinishedAt = ppt(finished)
	if outJSON != nil {
		r.Output = json.RawMessage(*outJSON)
	}
	return r, nil
}

func (t runTx) Create(ctx context.Context, rec *store.RunRecord) error {
	_, err := t.q.ExecContext(ctx,
		`INSERT INTO runs (`+runCols+`) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		rec.Scope, rec.ID, rec.TaskID, rec.PreviousRunID,
		rec.ParentRunID, rec.ParentCallID, rec.Status,
		rec.WaitReason, rec.Version, rec.OwnerEpoch, rec.Turn,
		jmust(rec.Definition), rec.DefinitionDigest, jmust(rec.Usage),
		int64(rec.ActiveTime),
		rec.Result, errCode(rec.Error), errMsg(rec.Error),
		boolInt(rec.CancelRequested), rec.ContextStartSeq,
		tstr(rec.CreatedAt), tstr(rec.UpdatedAt), ptstr(rec.FinishedAt),
		jnull(rec.Output), rec.Principal)
	if err != nil {
		if t.d.IsConstraint(err) {
			// the one-active-run index (SQLite names its columns, MySQL
			// the key)
			if strings.Contains(err.Error(), t.d.ActiveRun) {
				return schema.Errorf(schema.CodeTaskBusy,
					"task %s already has an active run", rec.TaskID)
			}
			return schema.Wrap(err, schema.CodeStateConflict, "run conflict")
		}
		return err
	}
	return nil
}

func (t runTx) Get(ctx context.Context, scope, id string) (store.RunRecord, error) {
	return t.get(ctx, scope, id)
}

func (t runTx) get(ctx context.Context, scope, id string) (store.RunRecord, error) {
	r, err := t.scan(t.q.QueryRowContext(ctx,
		`SELECT `+runCols+` FROM runs WHERE scope = ? AND id = ?`, scope, id))
	if err != nil {
		return r, mapErr(err, "run "+id)
	}
	return r, nil
}

func (t runTx) Update(ctx context.Context, rec *store.RunRecord, expectedVersion int64) error {
	res, err := t.q.ExecContext(ctx,
		`UPDATE runs SET task_id = ?, previous_run_id = ?, status = ?,
		   wait_reason = ?, version = version + 1, owner_epoch = ?, turn = ?,
		   definition_json = ?, definition_digest = ?, usage_json = ?,
		   active_time_ns = ?,
		   result = ?, error_code = ?, error_message = ?,
		   cancel_requested = ?, context_start_seq = ?,
		   created_at = ?, updated_at = ?, finished_at = ?,
		   output_json = ?,
		   parent_run_id = ?, parent_call_id = ?
		 WHERE scope = ? AND id = ? AND version = ?`,
		rec.TaskID, rec.PreviousRunID, rec.Status, rec.WaitReason,
		rec.OwnerEpoch, rec.Turn,
		jmust(rec.Definition), rec.DefinitionDigest, jmust(rec.Usage),
		int64(rec.ActiveTime),
		rec.Result, errCode(rec.Error), errMsg(rec.Error),
		boolInt(rec.CancelRequested), rec.ContextStartSeq,
		tstr(rec.CreatedAt), tstr(rec.UpdatedAt), ptstr(rec.FinishedAt),
		jnull(rec.Output),
		rec.ParentRunID, rec.ParentCallID,
		rec.Scope, rec.ID, expectedVersion)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		if _, gerr := t.get(ctx, rec.Scope, rec.ID); gerr != nil {
			return gerr // not found
		}
		return schema.Errorf(schema.CodeStateConflict,
			"run %s version mismatch", rec.ID)
	}
	rec.Version = expectedVersion + 1
	return nil
}

func (t runTx) list(ctx context.Context, where string, args ...any) ([]store.RunRecord, error) {
	rows, err := t.q.QueryContext(ctx,
		`SELECT `+runCols+` FROM runs WHERE `+where+` ORDER BY created_at, id`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.RunRecord
	for rows.Next() {
		r, err := t.scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (t runTx) ListByStatus(ctx context.Context, scope string, status []string) ([]store.RunRecord, error) {
	if len(status) == 0 {
		return nil, nil
	}
	if scope == "" {
		// The scheduler claims across scopes.
		return t.list(ctx, `status IN (`+inList(status)+`)`, inArgs(status)...)
	}
	args := append([]any{scope}, inArgs(status)...)
	return t.list(ctx, `scope = ? AND status IN (`+inList(status)+`)`, args...)
}

func (t runTx) ListByTask(ctx context.Context, scope, taskID string) ([]store.RunRecord, error) {
	return t.list(ctx, `scope = ? AND task_id = ?`, scope, taskID)
}

func (t runTx) LatestByTask(ctx context.Context, scope, taskID string) (store.RunRecord, bool, error) {
	rs, err := t.list(ctx, `scope = ? AND task_id = ?`, scope, taskID)
	if err != nil || len(rs) == 0 {
		return store.RunRecord{}, false, err
	}
	return rs[len(rs)-1], true, nil
}

func (t runTx) ListRecent(ctx context.Context, scope string, limit int) ([]store.RunRecord, error) {
	rows, err := t.q.QueryContext(ctx,
		`SELECT `+runCols+` FROM runs WHERE scope = ?
		 ORDER BY created_at DESC, id DESC LIMIT ?`, scope, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.RunRecord
	for rows.Next() {
		r, err := t.scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (t runTx) ListChildren(ctx context.Context, scope, parentRunID string) ([]store.RunRecord, error) {
	return t.list(ctx, `scope = ? AND parent_run_id = ?`, scope, parentRunID)
}

func errCode(e *store.ErrorInfo) string {
	if e == nil {
		return ""
	}
	return string(e.Code)
}

func errMsg(e *store.ErrorInfo) string {
	if e == nil {
		return ""
	}
	return e.Message
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// --- messages -------------------------------------------------------------

type msgTx struct{ *sqlTx }

func (t msgTx) NextSeq(ctx context.Context, scope, runID string) (int64, error) {
	var v int64
	err := t.q.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(seq), 0) + 1 FROM messages WHERE run_id = ?`, runID).Scan(&v)
	return v, err
}

func (t msgTx) Append(ctx context.Context, rec *store.MessageRecord) error {
	_, err := t.q.ExecContext(ctx,
		`INSERT INTO messages (run_id, seq, message_json) VALUES (?, ?, ?)`,
		rec.RunID, rec.Seq, jmust(rec.Message))
	if err != nil && t.d.IsConstraint(err) {
		return schema.Wrap(err, schema.CodeStateConflict, "message seq conflict")
	}
	return err
}

func (t msgTx) AppendBlocks(ctx context.Context, scope, runID string, seq int64, blocks []schema.Block) error {
	var js string
	err := t.q.QueryRowContext(ctx,
		`SELECT message_json FROM messages WHERE run_id = ? AND seq = ?`, runID, seq).Scan(&js)
	if err != nil {
		return mapErr(err, "message")
	}
	var m schema.Message
	if err := json.Unmarshal([]byte(js), &m); err != nil {
		return err
	}
	m.Content = append(m.Content, blocks...)
	_, err = t.q.ExecContext(ctx,
		`UPDATE messages SET message_json = ? WHERE run_id = ? AND seq = ?`,
		jmust(m), runID, seq)
	return err
}

func (t msgTx) List(ctx context.Context, scope, runID string) ([]store.MessageRecord, error) {
	return t.ListFrom(ctx, scope, runID, 0)
}

func (t msgTx) ListFrom(ctx context.Context, scope, runID string, from int64) ([]store.MessageRecord, error) {
	rows, err := t.q.QueryContext(ctx,
		`SELECT run_id, seq, message_json FROM messages WHERE run_id = ? AND seq >= ? ORDER BY seq`, runID, from)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.MessageRecord
	for rows.Next() {
		var r store.MessageRecord
		var js string
		if err := rows.Scan(&r.RunID, &r.Seq, &js); err != nil {
			return nil, err
		}
		if err := junmarshal(js, &r.Message); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// --- inputs ---------------------------------------------------------------

type inputTx struct{ *sqlTx }

const inputCols = `scope, id, task_id, target_run, mode, status, queue_seq, payload_hash, content_json, created_at`

func (t inputTx) scanRows(rows *sql.Rows) ([]store.InputRecord, error) {
	defer rows.Close()
	var out []store.InputRecord
	for rows.Next() {
		var r store.InputRecord
		var cj, created string
		if err := rows.Scan(&r.Scope, &r.ID, &r.TaskID, &r.TargetRun, &r.Mode,
			&r.Status, &r.QueueSeq, &r.PayloadHash, &cj, &created); err != nil {
			return nil, err
		}
		if err := junmarshal(cj, &r.Content); err != nil {
			return nil, err
		}
		r.CreatedAt = ptime(created)
		out = append(out, r)
	}
	return out, rows.Err()
}

func (t inputTx) get(ctx context.Context, scope, id string) (store.InputRecord, error) {
	var r store.InputRecord
	var cj, created string
	err := t.q.QueryRowContext(ctx,
		`SELECT `+inputCols+` FROM inputs WHERE scope = ? AND id = ?`, scope, id).
		Scan(&r.Scope, &r.ID, &r.TaskID, &r.TargetRun, &r.Mode,
			&r.Status, &r.QueueSeq, &r.PayloadHash, &cj, &created)
	if err != nil {
		return r, mapErr(err, "input "+id)
	}
	if err := junmarshal(cj, &r.Content); err != nil {
		return r, err
	}
	r.CreatedAt = ptime(created)
	return r, nil
}

func (t inputTx) Get(ctx context.Context, scope, id string) (store.InputRecord, error) {
	return t.get(ctx, scope, id)
}

func (t inputTx) Insert(ctx context.Context, rec *store.InputRecord) (*store.InputRecord, bool, error) {
	_, err := t.q.ExecContext(ctx,
		`INSERT INTO inputs (`+inputCols+`) VALUES (?,?,?,?,?,?,?,?,?,?)`,
		rec.Scope, rec.ID, rec.TaskID, rec.TargetRun, rec.Mode, rec.Status,
		rec.QueueSeq, rec.PayloadHash, jmust(rec.Content), tstr(rec.CreatedAt))
	if err == nil {
		return nil, false, nil
	}
	if !t.d.IsConstraint(err) {
		return nil, false, err
	}
	existing, gerr := t.get(ctx, rec.Scope, rec.ID)
	if gerr != nil {
		return nil, false, gerr
	}
	if existing.PayloadHash != rec.PayloadHash {
		return nil, false, schema.Errorf(schema.CodeStateConflict,
			"input %s exists with different payload", rec.ID)
	}
	return &existing, true, nil
}

func (t inputTx) UpdateStatus(ctx context.Context, scope, id string, from []string, to string) (store.InputRecord, error) {
	args := append([]any{to}, inArgs(from)...)
	args = append(args, scope, id)
	res, err := t.q.ExecContext(ctx,
		`UPDATE inputs SET status = ? WHERE status IN (`+inList(from)+`) AND scope = ? AND id = ?`,
		args...)
	if err != nil {
		return store.InputRecord{}, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		cur, gerr := t.get(ctx, scope, id)
		if gerr != nil {
			return cur, gerr
		}
		return cur, schema.Errorf(schema.CodeStateConflict,
			"input %s status %s not in %v", id, cur.Status, from)
	}
	return t.get(ctx, scope, id)
}

func (t inputTx) AcceptedSteer(ctx context.Context, scope, runID string) ([]store.InputRecord, error) {
	rows, err := t.q.QueryContext(ctx,
		`SELECT `+inputCols+` FROM inputs
		 WHERE scope = ? AND target_run = ? AND mode = 'steer' AND status = 'accepted'
		 ORDER BY created_at, id`, scope, runID)
	if err != nil {
		return nil, err
	}
	return t.scanRows(rows)
}

func (t inputTx) OldestQueuedEnqueue(ctx context.Context, scope, taskID string) (store.InputRecord, bool, error) {
	rows, err := t.q.QueryContext(ctx,
		`SELECT `+inputCols+` FROM inputs
		 WHERE scope = ? AND task_id = ? AND mode = 'enqueue' AND status = 'queued'
		 ORDER BY queue_seq LIMIT 1`, scope, taskID)
	if err != nil {
		return store.InputRecord{}, false, err
	}
	recs, err := t.scanRows(rows)
	if err != nil || len(recs) == 0 {
		return store.InputRecord{}, false, err
	}
	return recs[0], true, nil
}

func (t inputTx) NextQueueSeq(ctx context.Context, scope, taskID string) (int64, error) {
	var v int64
	err := t.q.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(queue_seq), 0) + 1 FROM inputs
		 WHERE scope = ? AND task_id = ? AND mode = 'enqueue'`, scope, taskID).Scan(&v)
	return v, err
}

// --- calls ----------------------------------------------------------------

type callTx struct{ *sqlTx }

const callCols = `scope, run_id, turn, idx, call_id, name, input, args_hash,
	effect, idempotent, status, attempt, result_json, note, updated_at`

func (t callTx) Insert(ctx context.Context, rec *store.CallRecord) error {
	_, err := t.q.ExecContext(ctx,
		`INSERT INTO tool_calls (`+callCols+`) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		rec.Scope, rec.RunID, rec.Turn, rec.Idx, rec.CallID, rec.Name,
		string(rec.Input), rec.ArgsHash, string(rec.Effect),
		boolInt(rec.Idempotent), rec.Status, rec.Attempt,
		resJSON(rec.Result), rec.Note, tstr(rec.UpdatedAt))
	if err != nil && t.d.IsConstraint(err) {
		return schema.Wrap(err, schema.CodeStateConflict, "call conflict")
	}
	return err
}

func resJSON(r *tool.Result) *string {
	if r == nil {
		return nil
	}
	s := jmust(r)
	return &s
}

func (t callTx) Get(ctx context.Context, scope, callID string) (store.CallRecord, error) {
	var r store.CallRecord
	var input string
	var res *string
	var idem int
	var updated string
	err := t.q.QueryRowContext(ctx,
		`SELECT `+callCols+` FROM tool_calls WHERE scope = ? AND call_id = ?`,
		scope, callID).
		Scan(&r.Scope, &r.RunID, &r.Turn, &r.Idx, &r.CallID, &r.Name,
			&input, &r.ArgsHash, &r.Effect, &idem, &r.Status, &r.Attempt,
			&res, &r.Note, &updated)
	if err != nil {
		return r, mapErr(err, "call "+callID)
	}
	r.Input = json.RawMessage(input)
	r.Idempotent = idem != 0
	r.UpdatedAt = ptime(updated)
	if res != nil {
		var tr tool.Result
		if err := junmarshal(*res, &tr); err != nil {
			return r, err
		}
		r.Result = &tr
	}
	return r, nil
}

func (t callTx) Update(ctx context.Context, rec *store.CallRecord) error {
	res, err := t.q.ExecContext(ctx,
		`UPDATE tool_calls SET status = ?, attempt = ?, result_json = ?,
		   note = ?, updated_at = ?, input = ?, args_hash = ?
		 WHERE scope = ? AND call_id = ?`,
		rec.Status, rec.Attempt, resJSON(rec.Result), rec.Note,
		tstr(rec.UpdatedAt), string(rec.Input), rec.ArgsHash, rec.Scope, rec.CallID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return notFound("call " + rec.CallID)
	}
	return nil
}

func (t callTx) SaveResult(ctx context.Context, scope, callID string, attempt int, res *tool.Result, status, note string) (bool, error) {
	r, err := t.q.ExecContext(ctx,
		`UPDATE tool_calls SET status = ?, result_json = ?, note = ?, updated_at = ?
		 WHERE scope = ? AND call_id = ? AND attempt = ? AND result_json IS NULL`,
		status, resJSON(res), note, tstr(time.Now()), scope, callID, attempt)
	if err != nil {
		return false, err
	}
	if n, _ := r.RowsAffected(); n > 0 {
		return false, nil
	}
	// Already consumed (result saved or attempt moved on) → idempotent dup.
	cur, gerr := t.Get(ctx, scope, callID)
	if gerr != nil {
		return false, gerr
	}
	if cur.Attempt != attempt || cur.Result != nil {
		return true, nil
	}
	return false, schema.Errorf(schema.CodeStateConflict,
		"call %s attempt %d not consumable", callID, attempt)
}

func (t callTx) Exists(ctx context.Context, callID string) (bool, error) {
	var n int
	err := t.q.QueryRowContext(ctx,
		`SELECT COUNT(1) FROM tool_calls WHERE call_id = ?`, callID).Scan(&n)
	return n > 0, err
}

func (t callTx) ListByRun(ctx context.Context, scope, runID string) ([]store.CallRecord, error) {
	rows, err := t.q.QueryContext(ctx,
		`SELECT `+callCols+` FROM tool_calls
		 WHERE scope = ? AND run_id = ? ORDER BY turn, idx`, scope, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.CallRecord
	for rows.Next() {
		var r store.CallRecord
		var input string
		var res *string
		var idem int
		var updated string
		if err := rows.Scan(&r.Scope, &r.RunID, &r.Turn, &r.Idx, &r.CallID,
			&r.Name, &input, &r.ArgsHash, &r.Effect, &idem, &r.Status,
			&r.Attempt, &res, &r.Note, &updated); err != nil {
			return nil, err
		}
		r.Input = json.RawMessage(input)
		r.Idempotent = idem != 0
		r.UpdatedAt = ptime(updated)
		if res != nil {
			var tr tool.Result
			if err := junmarshal(*res, &tr); err != nil {
				return nil, err
			}
			r.Result = &tr
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// --- approvals ------------------------------------------------------------

type approvalTx struct{ *sqlTx }

const approvalCols = `scope, call_id, run_id, args_hash, decision, actor, version, expires_at, decided_at`

func (t approvalTx) scan(row interface{ Scan(...any) error }) (store.ApprovalRecord, error) {
	var r store.ApprovalRecord
	var expires, decided *string
	err := row.Scan(&r.Scope, &r.CallID, &r.RunID, &r.ArgsHash,
		&r.Decision, &r.Actor, &r.Version, &expires, &decided)
	r.ExpiresAt = ppt(expires)
	r.DecidedAt = ppt(decided)
	return r, err
}

func (t approvalTx) Create(ctx context.Context, rec *store.ApprovalRecord) error {
	_, err := t.q.ExecContext(ctx,
		`INSERT INTO approvals (`+approvalCols+`) VALUES (?,?,?,?,?,?,?,?,?)`,
		rec.Scope, rec.CallID, rec.RunID, rec.ArgsHash, rec.Decision,
		rec.Actor, rec.Version, ptstr(rec.ExpiresAt), ptstr(rec.DecidedAt))
	if err != nil && t.d.IsConstraint(err) {
		return schema.Wrap(err, schema.CodeStateConflict, "approval conflict")
	}
	return err
}

func (t approvalTx) Get(ctx context.Context, scope, callID string) (store.ApprovalRecord, error) {
	r, err := t.scan(t.q.QueryRowContext(ctx,
		`SELECT `+approvalCols+` FROM approvals WHERE scope = ? AND call_id = ?`,
		scope, callID))
	if err != nil {
		return r, mapErr(err, "approval "+callID)
	}
	return r, nil
}

func (t approvalTx) Decide(ctx context.Context, scope, callID, decision, actor string, expectedVersion int64, decidedAt time.Time) (store.ApprovalRecord, error) {
	res, err := t.q.ExecContext(ctx,
		`UPDATE approvals SET decision = ?, actor = ?, version = version + 1, decided_at = ?
		 WHERE scope = ? AND call_id = ? AND decision = 'pending' AND version = ?`,
		decision, actor, tstr(decidedAt), scope, callID, expectedVersion)
	if err != nil {
		return store.ApprovalRecord{}, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		cur, gerr := t.Get(ctx, scope, callID)
		if gerr != nil {
			return cur, gerr
		}
		return cur, schema.Errorf(schema.CodeStateConflict,
			"approval %s already decided or version mismatch", callID)
	}
	return t.Get(ctx, scope, callID)
}

func (t approvalTx) PendingForRun(ctx context.Context, scope, runID string) ([]store.ApprovalRecord, error) {
	return t.list(ctx, `scope = ? AND run_id = ? AND decision = 'pending'`, scope, runID)
}

func (t approvalTx) ListExpired(ctx context.Context, scope string, now time.Time) ([]store.ApprovalRecord, error) {
	where := `decision = 'pending' AND expires_at IS NOT NULL AND expires_at <= ?`
	args := []any{tstr(now)}
	if scope != "" {
		where = `scope = ? AND ` + where
		args = append([]any{scope}, args...)
	}
	return t.list(ctx, where, args...)
}

func (t approvalTx) list(ctx context.Context, where string, args ...any) ([]store.ApprovalRecord, error) {
	rows, err := t.q.QueryContext(ctx,
		`SELECT `+approvalCols+` FROM approvals WHERE `+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.ApprovalRecord
	for rows.Next() {
		r, err := t.scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// --- events ---------------------------------------------------------------

type eventTx struct{ *sqlTx }

func (t eventTx) Append(ctx context.Context, ev *schema.Event) (int64, error) {
	var seq int64
	err := t.q.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(seq), 0) + 1 FROM events WHERE scope = ? AND run_id = ?`,
		ev.Scope, ev.RunID).Scan(&seq)
	if err != nil {
		return 0, err
	}
	ev.Seq = seq
	ev.SchemaVersion = schema.EventSchemaVersion
	_, err = t.q.ExecContext(ctx,
		`INSERT INTO events (scope, run_id, seq, event_json) VALUES (?,?,?,?)`,
		ev.Scope, ev.RunID, seq, jmust(ev))
	if err != nil {
		return 0, err
	}
	return seq, nil
}

func (t eventTx) List(ctx context.Context, q store.EventQuery) ([]schema.Event, error) {
	return t.list(ctx, q)
}

func (t eventTx) list(ctx context.Context, q store.EventQuery) ([]schema.Event, error) {
	query := `SELECT event_json FROM events WHERE scope = ? AND run_id = ? AND seq > ? ORDER BY seq`
	args := []any{q.Scope, q.RunID, q.AfterSeq}
	if q.Limit > 0 {
		query += ` LIMIT ?`
		args = append(args, q.Limit)
	}
	rows, err := t.q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []schema.Event
	for rows.Next() {
		var js string
		if err := rows.Scan(&js); err != nil {
			return nil, err
		}
		var ev schema.Event
		if err := junmarshal(js, &ev); err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}

// --- request keys ---------------------------------------------------------

type requestTx struct{ *sqlTx }

func (t requestTx) Check(ctx context.Context, scope, route, key string) (store.RequestRecord, bool, error) {
	var r store.RequestRecord
	var resp string
	err := t.q.QueryRowContext(ctx,
		`SELECT scope, route, `+t.d.reqKey()+`, body_hash, response_json FROM request_keys
		 WHERE scope = ? AND route = ? AND `+t.d.reqKey()+` = ?`, scope, route, key).
		Scan(&r.Scope, &r.Route, &r.Key, &r.BodyHash, &resp)
	if errors.Is(err, sql.ErrNoRows) {
		return r, false, nil
	}
	if err != nil {
		return r, false, err
	}
	r.Response = json.RawMessage(resp)
	return r, true, nil
}

func (t requestTx) Put(ctx context.Context, rec *store.RequestRecord) error {
	_, err := t.q.ExecContext(ctx,
		`INSERT INTO request_keys (scope, route, `+t.d.reqKey()+`, body_hash, response_json)
		 VALUES (?,?,?,?,?)`,
		rec.Scope, rec.Route, rec.Key, rec.BodyHash, string(rec.Response))
	if err != nil && t.d.IsConstraint(err) {
		return schema.Wrap(err, schema.CodeStateConflict, "request key conflict")
	}
	return err
}
