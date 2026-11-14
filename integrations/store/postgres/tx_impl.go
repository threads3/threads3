package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// --- meta -----------------------------------------------------------------

type metaTx struct{ *sqlTx }

func (t metaTx) SchemaVersion(ctx context.Context) (int, error) {
	var v int
	err := t.q.QueryRow(ctx,
		`SELECT schema_version FROM meta WHERE id = 1`).Scan(&v)
	return v, err
}

func (t metaTx) Epoch(ctx context.Context) (int64, error) {
	var v int64
	err := t.q.QueryRow(ctx,
		`SELECT coordinator_epoch FROM meta WHERE id = 1`).Scan(&v)
	return v, err
}

func (t metaTx) NextEpoch(ctx context.Context) (int64, error) {
	var v int64
	err := t.q.QueryRow(ctx,
		`UPDATE meta SET coordinator_epoch = coordinator_epoch + 1
		 WHERE id = 1 RETURNING coordinator_epoch`).Scan(&v)
	return v, err
}

// --- tasks ----------------------------------------------------------------

type taskTx struct{ *sqlTx }

func (t taskTx) Get(ctx context.Context, scope, id string) (store.TaskRecord, error) {
	var r store.TaskRecord
	err := t.q.QueryRow(ctx,
		`SELECT scope, id, dispatch_policy, queue_seq, created_at, updated_at
		 FROM tasks WHERE scope = $1 AND id = $2`, scope, id).
		Scan(&r.Scope, &r.ID, &r.DispatchPolicy, &r.QueueSeq, &r.CreatedAt, &r.UpdatedAt)
	if err != nil {
		return r, mapErr(err, "task "+id)
	}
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
	now := time.Now()
	tag, err := t.q.Exec(ctx,
		`INSERT INTO tasks (scope, id, dispatch_policy, queue_seq, created_at, updated_at)
		 VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING`,
		scope, id, store.DispatchActive, seq, now, now)
	if err != nil {
		return r, err
	}
	_ = tag
	return t.Get(ctx, scope, id)
}

func (t taskTx) SetDispatchPolicy(ctx context.Context, scope, id, policy string) error {
	tag, err := t.q.Exec(ctx,
		`UPDATE tasks SET dispatch_policy = $1, updated_at = $2 WHERE scope = $3 AND id = $4`,
		policy, time.Now(), scope, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return notFound("task " + id)
	}
	return nil
}

func (t taskTx) NextQueueSeq(ctx context.Context, scope string) (int64, error) {
	var v int64
	err := t.q.QueryRow(ctx,
		`SELECT COALESCE(MAX(queue_seq), 0) + 1 FROM tasks WHERE scope = $1`, scope).Scan(&v)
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
	var activeNs int64
	var finished *time.Time
	var outJSON []byte
	err := row.Scan(&r.Scope, &r.ID, &r.TaskID, &r.PreviousRunID,
		&r.ParentRunID, &r.ParentCallID, &r.Status,
		&r.WaitReason, &r.Version, &r.OwnerEpoch, &r.Turn,
		&defJSON, &r.DefinitionDigest, &usageJSON, &activeNs,
		&r.Result, &errCode, &errMsg, &r.CancelRequested, &r.ContextStartSeq,
		&r.CreatedAt, &r.UpdatedAt, &finished, &outJSON, &r.Principal)
	if err != nil {
		return r, err
	}
	if len(outJSON) > 0 {
		r.Output = json.RawMessage(outJSON)
	}
	if err := errors.Join(junmarshal(defJSON, &r.Definition), junmarshal(usageJSON, &r.Usage)); err != nil {
		return r, err
	}
	if errCode != "" {
		r.Error = &store.ErrorInfo{Code: schema.Code(errCode), Message: errMsg}
	}
	r.ActiveTime = time.Duration(activeNs)
	r.FinishedAt = finished
	return r, nil
}

func (t runTx) Create(ctx context.Context, rec *store.RunRecord) error {
	_, err := t.q.Exec(ctx,
		`INSERT INTO runs (`+runCols+`) VALUES (`+dollars(1, 25)+`)`,
		rec.Scope, rec.ID, rec.TaskID, rec.PreviousRunID,
		rec.ParentRunID, rec.ParentCallID, rec.Status,
		rec.WaitReason, rec.Version, rec.OwnerEpoch, rec.Turn,
		jmust(rec.Definition), rec.DefinitionDigest, jmust(rec.Usage),
		int64(rec.ActiveTime),
		rec.Result, errCodeStr(rec.Error), errMsgStr(rec.Error),
		rec.CancelRequested, rec.ContextStartSeq,
		rec.CreatedAt, rec.UpdatedAt, rec.FinishedAt,
		jnull(rec.Output), rec.Principal)
	if err != nil {
		if isUnique(err, "runs_one_active") {
			return schema.Errorf(schema.CodeTaskBusy,
				"task %s already has an active run", rec.TaskID)
		}
		if isUnique(err, "") {
			return schema.Wrap(err, schema.CodeStateConflict, "run conflict")
		}
		return err
	}
	return nil
}

func (t runTx) Get(ctx context.Context, scope, id string) (store.RunRecord, error) {
	r, err := t.scan(t.q.QueryRow(ctx,
		`SELECT `+runCols+` FROM runs WHERE scope = $1 AND id = $2`, scope, id))
	if err != nil {
		return r, mapErr(err, "run "+id)
	}
	return r, nil
}

func (t runTx) Update(ctx context.Context, rec *store.RunRecord, expectedVersion int64) error {
	tag, err := t.q.Exec(ctx,
		`UPDATE runs SET task_id = $1, previous_run_id = $2, status = $3,
		   wait_reason = $4, version = version + 1, owner_epoch = $5, turn = $6,
		   definition_json = $7, definition_digest = $8, usage_json = $9,
		   active_time_ns = $10,
		   result = $11, error_code = $12, error_message = $13,
		   cancel_requested = $14, context_start_seq = $15,
		   created_at = $16, updated_at = $17, finished_at = $18,
		   output_json = $19,
		   parent_run_id = $20, parent_call_id = $21
		 WHERE scope = $22 AND id = $23 AND version = $24`,
		rec.TaskID, rec.PreviousRunID, rec.Status, rec.WaitReason,
		rec.OwnerEpoch, rec.Turn,
		jmust(rec.Definition), rec.DefinitionDigest, jmust(rec.Usage),
		int64(rec.ActiveTime),
		rec.Result, errCodeStr(rec.Error), errMsgStr(rec.Error),
		rec.CancelRequested, rec.ContextStartSeq,
		rec.CreatedAt, rec.UpdatedAt, rec.FinishedAt,
		jnull(rec.Output),
		rec.ParentRunID, rec.ParentCallID,
		rec.Scope, rec.ID, expectedVersion)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		if _, gerr := t.Get(ctx, rec.Scope, rec.ID); gerr != nil {
			return gerr // not found
		}
		return schema.Errorf(schema.CodeStateConflict,
			"run %s version mismatch", rec.ID)
	}
	rec.Version = expectedVersion + 1
	return notifyRun(ctx, t.q, rec.Scope, rec.ID)
}

func (t runTx) list(ctx context.Context, where string, args ...any) ([]store.RunRecord, error) {
	rows, err := t.q.Query(ctx,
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
		return t.list(ctx, `status IN (`+dollars(1, len(status))+`)`, inArgs(status)...)
	}
	args := append([]any{scope}, inArgs(status)...)
	return t.list(ctx, `scope = $1 AND status IN (`+dollars(2, len(status))+`)`, args...)
}

func (t runTx) ListByTask(ctx context.Context, scope, taskID string) ([]store.RunRecord, error) {
	return t.list(ctx, `scope = $1 AND task_id = $2`, scope, taskID)
}

func (t runTx) LatestByTask(ctx context.Context, scope, taskID string) (store.RunRecord, bool, error) {
	rs, err := t.list(ctx, `scope = $1 AND task_id = $2`, scope, taskID)
	if err != nil || len(rs) == 0 {
		return store.RunRecord{}, false, err
	}
	return rs[len(rs)-1], true, nil
}

func (t runTx) ListRecent(ctx context.Context, scope string, limit int) ([]store.RunRecord, error) {
	rows, err := t.q.Query(ctx,
		`SELECT `+runCols+` FROM runs WHERE scope = $1
		 ORDER BY created_at DESC, id DESC LIMIT $2`, scope, limit)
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
	return t.list(ctx, `scope = $1 AND parent_run_id = $2`, scope, parentRunID)
}

func errCodeStr(e *store.ErrorInfo) string {
	if e == nil {
		return ""
	}
	return string(e.Code)
}

func errMsgStr(e *store.ErrorInfo) string {
	if e == nil {
		return ""
	}
	return e.Message
}

// --- messages -------------------------------------------------------------

type msgTx struct{ *sqlTx }

func (t msgTx) NextSeq(ctx context.Context, scope, runID string) (int64, error) {
	var v int64
	err := t.q.QueryRow(ctx,
		`SELECT COALESCE(MAX(seq), 0) + 1 FROM messages WHERE run_id = $1`, runID).Scan(&v)
	return v, err
}

func (t msgTx) Append(ctx context.Context, rec *store.MessageRecord) error {
	_, err := t.q.Exec(ctx,
		`INSERT INTO messages (run_id, seq, message_json) VALUES ($1,$2,$3)`,
		rec.RunID, rec.Seq, jmust(rec.Message))
	if err != nil && isUnique(err, "") {
		return schema.Wrap(err, schema.CodeStateConflict, "message seq conflict")
	}
	return err
}

func (t msgTx) AppendBlocks(ctx context.Context, scope, runID string, seq int64, blocks []schema.Block) error {
	var js string
	err := t.q.QueryRow(ctx,
		`SELECT message_json FROM messages WHERE run_id = $1 AND seq = $2`, runID, seq).Scan(&js)
	if err != nil {
		return mapErr(err, "message")
	}
	var m schema.Message
	if err := json.Unmarshal([]byte(js), &m); err != nil {
		return err
	}
	m.Content = append(m.Content, blocks...)
	_, err = t.q.Exec(ctx,
		`UPDATE messages SET message_json = $1 WHERE run_id = $2 AND seq = $3`,
		jmust(m), runID, seq)
	return err
}

func (t msgTx) List(ctx context.Context, scope, runID string) ([]store.MessageRecord, error) {
	return t.ListFrom(ctx, scope, runID, 0)
}

func (t msgTx) ListFrom(ctx context.Context, scope, runID string, from int64) ([]store.MessageRecord, error) {
	rows, err := t.q.Query(ctx,
		`SELECT run_id, seq, message_json FROM messages WHERE run_id = $1 AND seq >= $2 ORDER BY seq`, runID, from)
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

func (t inputTx) scanRows(rows pgx.Rows) ([]store.InputRecord, error) {
	defer rows.Close()
	var out []store.InputRecord
	for rows.Next() {
		var r store.InputRecord
		var cj string
		if err := rows.Scan(&r.Scope, &r.ID, &r.TaskID, &r.TargetRun, &r.Mode,
			&r.Status, &r.QueueSeq, &r.PayloadHash, &cj, &r.CreatedAt); err != nil {
			return nil, err
		}
		if err := junmarshal(cj, &r.Content); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (t inputTx) get(ctx context.Context, scope, id string) (store.InputRecord, error) {
	var r store.InputRecord
	var cj string
	err := t.q.QueryRow(ctx,
		`SELECT `+inputCols+` FROM inputs WHERE scope = $1 AND id = $2`, scope, id).
		Scan(&r.Scope, &r.ID, &r.TaskID, &r.TargetRun, &r.Mode,
			&r.Status, &r.QueueSeq, &r.PayloadHash, &cj, &r.CreatedAt)
	if err != nil {
		return r, mapErr(err, "input "+id)
	}
	if err := junmarshal(cj, &r.Content); err != nil {
		return r, err
	}
	return r, nil
}

func (t inputTx) Get(ctx context.Context, scope, id string) (store.InputRecord, error) {
	return t.get(ctx, scope, id)
}

func (t inputTx) Insert(ctx context.Context, rec *store.InputRecord) (*store.InputRecord, bool, error) {
	// ON CONFLICT DO NOTHING: a raised 23505 would abort the whole
	// transaction, but the dedup contract requires reading the existing
	// row in the same tx afterwards.
	tag, err := t.q.Exec(ctx,
		`INSERT INTO inputs (`+inputCols+`) VALUES (`+dollars(1, 10)+`)
		 ON CONFLICT (scope, id) DO NOTHING`,
		rec.Scope, rec.ID, rec.TaskID, rec.TargetRun, rec.Mode, rec.Status,
		rec.QueueSeq, rec.PayloadHash, jmust(rec.Content), rec.CreatedAt)
	if err != nil {
		return nil, false, err
	}
	if tag.RowsAffected() > 0 {
		return nil, false, nil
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
	tag, err := t.q.Exec(ctx,
		fmt.Sprintf(`UPDATE inputs SET status = $1 WHERE status IN (%s) AND scope = $%d AND id = $%d`,
			dollars(2, len(from)), 2+len(from), 3+len(from)),
		args...)
	if err != nil {
		return store.InputRecord{}, err
	}
	if tag.RowsAffected() == 0 {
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
	rows, err := t.q.Query(ctx,
		`SELECT `+inputCols+` FROM inputs
		 WHERE scope = $1 AND target_run = $2 AND mode = 'steer' AND status = 'accepted'
		 ORDER BY created_at, id`, scope, runID)
	if err != nil {
		return nil, err
	}
	return t.scanRows(rows)
}

func (t inputTx) OldestQueuedEnqueue(ctx context.Context, scope, taskID string) (store.InputRecord, bool, error) {
	rows, err := t.q.Query(ctx,
		`SELECT `+inputCols+` FROM inputs
		 WHERE scope = $1 AND task_id = $2 AND mode = 'enqueue' AND status = 'queued'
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
	err := t.q.QueryRow(ctx,
		`SELECT COALESCE(MAX(queue_seq), 0) + 1 FROM inputs
		 WHERE scope = $1 AND task_id = $2 AND mode = 'enqueue'`, scope, taskID).Scan(&v)
	return v, err
}

// --- calls ----------------------------------------------------------------

type callTx struct{ *sqlTx }

const callCols = `scope, run_id, turn, idx, call_id, name, input, args_hash,
	effect, idempotent, status, attempt, result_json, note, updated_at`

func (t callTx) Insert(ctx context.Context, rec *store.CallRecord) error {
	_, err := t.q.Exec(ctx,
		`INSERT INTO tool_calls (`+callCols+`) VALUES (`+dollars(1, 15)+`)`,
		rec.Scope, rec.RunID, rec.Turn, rec.Idx, rec.CallID, rec.Name,
		string(rec.Input), rec.ArgsHash, string(rec.Effect),
		rec.Idempotent, rec.Status, rec.Attempt,
		resJSON(rec.Result), rec.Note, rec.UpdatedAt)
	if err != nil && isUnique(err, "") {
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

func (t callTx) scan(row interface{ Scan(...any) error }) (store.CallRecord, error) {
	var r store.CallRecord
	var input string
	var res *string
	err := row.Scan(&r.Scope, &r.RunID, &r.Turn, &r.Idx, &r.CallID, &r.Name,
		&input, &r.ArgsHash, &r.Effect, &r.Idempotent, &r.Status, &r.Attempt,
		&res, &r.Note, &r.UpdatedAt)
	if err != nil {
		return r, err
	}
	r.Input = json.RawMessage(input)
	if res != nil {
		var tr tool.Result
		if err := junmarshal(*res, &tr); err != nil {
			return r, err
		}
		r.Result = &tr
	}
	return r, nil
}

func (t callTx) Get(ctx context.Context, scope, callID string) (store.CallRecord, error) {
	r, err := t.scan(t.q.QueryRow(ctx,
		`SELECT `+callCols+` FROM tool_calls WHERE scope = $1 AND call_id = $2`,
		scope, callID))
	if err != nil {
		return r, mapErr(err, "call "+callID)
	}
	return r, nil
}

func (t callTx) Update(ctx context.Context, rec *store.CallRecord) error {
	tag, err := t.q.Exec(ctx,
		`UPDATE tool_calls SET status = $1, attempt = $2, result_json = $3,
		   note = $4, updated_at = $5, input = $6, args_hash = $7
		 WHERE scope = $8 AND call_id = $9`,
		rec.Status, rec.Attempt, resJSON(rec.Result), rec.Note,
		rec.UpdatedAt, string(rec.Input), rec.ArgsHash, rec.Scope, rec.CallID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return notFound("call " + rec.CallID)
	}
	return nil
}

func (t callTx) SaveResult(ctx context.Context, scope, callID string, attempt int, res *tool.Result, status, note string) (bool, error) {
	tag, err := t.q.Exec(ctx,
		`UPDATE tool_calls SET status = $1, result_json = $2, note = $3, updated_at = $4
		 WHERE scope = $5 AND call_id = $6 AND attempt = $7 AND result_json IS NULL`,
		status, resJSON(res), note, time.Now(), scope, callID, attempt)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() > 0 {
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
	err := t.q.QueryRow(ctx,
		`SELECT COUNT(1) FROM tool_calls WHERE call_id = $1`, callID).Scan(&n)
	return n > 0, err
}

func (t callTx) ListByRun(ctx context.Context, scope, runID string) ([]store.CallRecord, error) {
	rows, err := t.q.Query(ctx,
		`SELECT `+callCols+` FROM tool_calls
		 WHERE scope = $1 AND run_id = $2 ORDER BY turn, idx`, scope, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.CallRecord
	for rows.Next() {
		r, err := t.scan(rows)
		if err != nil {
			return nil, err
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
	err := row.Scan(&r.Scope, &r.CallID, &r.RunID, &r.ArgsHash,
		&r.Decision, &r.Actor, &r.Version, &r.ExpiresAt, &r.DecidedAt)
	return r, err
}

func (t approvalTx) Create(ctx context.Context, rec *store.ApprovalRecord) error {
	_, err := t.q.Exec(ctx,
		`INSERT INTO approvals (`+approvalCols+`) VALUES (`+dollars(1, 9)+`)`,
		rec.Scope, rec.CallID, rec.RunID, rec.ArgsHash, rec.Decision,
		rec.Actor, rec.Version, rec.ExpiresAt, rec.DecidedAt)
	if err != nil && isUnique(err, "") {
		return schema.Wrap(err, schema.CodeStateConflict, "approval conflict")
	}
	return err
}

func (t approvalTx) Get(ctx context.Context, scope, callID string) (store.ApprovalRecord, error) {
	r, err := t.scan(t.q.QueryRow(ctx,
		`SELECT `+approvalCols+` FROM approvals WHERE scope = $1 AND call_id = $2`,
		scope, callID))
	if err != nil {
		return r, mapErr(err, "approval "+callID)
	}
	return r, nil
}

func (t approvalTx) Decide(ctx context.Context, scope, callID, decision, actor string, expectedVersion int64, decidedAt time.Time) (store.ApprovalRecord, error) {
	tag, err := t.q.Exec(ctx,
		`UPDATE approvals SET decision = $1, actor = $2, version = version + 1, decided_at = $3
		 WHERE scope = $4 AND call_id = $5 AND decision = 'pending' AND version = $6`,
		decision, actor, decidedAt, scope, callID, expectedVersion)
	if err != nil {
		return store.ApprovalRecord{}, err
	}
	if tag.RowsAffected() == 0 {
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
	return t.list(ctx, `scope = $1 AND run_id = $2 AND decision = 'pending'`, scope, runID)
}

func (t approvalTx) ListExpired(ctx context.Context, scope string, now time.Time) ([]store.ApprovalRecord, error) {
	where := `decision = 'pending' AND expires_at IS NOT NULL AND expires_at <= $1`
	args := []any{now}
	if scope != "" {
		where = `scope = $1 AND decision = 'pending' AND expires_at IS NOT NULL AND expires_at <= $2`
		args = []any{scope, now}
	}
	return t.list(ctx, where, args...)
}

func (t approvalTx) list(ctx context.Context, where string, args ...any) ([]store.ApprovalRecord, error) {
	rows, err := t.q.Query(ctx,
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
	// Serialize per-run event allocation on the run row so concurrent
	// writers cannot pick the same seq; task-level events (no run) take a
	// transaction-scoped advisory lock on their scope instead.
	if ev.RunID == "" {
		if _, err := t.q.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, "threads3-events\n"+ev.Scope); err != nil {
			return 0, err
		}
	} else {
		var id string
		if err := t.q.QueryRow(ctx,
			`SELECT id FROM runs WHERE scope = $1 AND id = $2 FOR UPDATE`,
			ev.Scope, ev.RunID).Scan(&id); err != nil {
			return 0, mapErr(err, "run "+ev.RunID)
		}
	}
	var seq int64
	err := t.q.QueryRow(ctx,
		`SELECT COALESCE(MAX(seq), 0) + 1 FROM events WHERE scope = $1 AND run_id = $2`,
		ev.Scope, ev.RunID).Scan(&seq)
	if err != nil {
		return 0, err
	}
	ev.Seq = seq
	ev.SchemaVersion = schema.EventSchemaVersion
	_, err = t.q.Exec(ctx,
		`INSERT INTO events (scope, run_id, seq, event_json) VALUES ($1,$2,$3,$4)`,
		ev.Scope, ev.RunID, seq, jmust(ev))
	if err != nil {
		return 0, err
	}
	return seq, notifyRun(ctx, t.q, ev.Scope, ev.RunID)
}

// RunChannel is the LISTEN/NOTIFY channel announcing committed run
// changes (new events, run row updates) to every engine on the database
// (design 20); the payload is scope + "\n" + run id. NOTIFY is
// transactional: listeners hear it only after commit, once per distinct
// payload per transaction.
const RunChannel = "threads3_runs"

func notifyRun(ctx context.Context, q querier, scope, runID string) error {
	_, err := q.Exec(ctx, `SELECT pg_notify($1, $2)`, RunChannel, scope+"\n"+runID)
	return err
}

func (t eventTx) List(ctx context.Context, q store.EventQuery) ([]schema.Event, error) {
	query := `SELECT event_json FROM events WHERE scope = $1 AND run_id = $2 AND seq > $3 ORDER BY seq`
	args := []any{q.Scope, q.RunID, q.AfterSeq}
	if q.Limit > 0 {
		query += ` LIMIT $4`
		args = append(args, q.Limit)
	}
	rows, err := t.q.Query(ctx, query, args...)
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
	err := t.q.QueryRow(ctx,
		`SELECT scope, route, key, body_hash, response_json FROM request_keys
		 WHERE scope = $1 AND route = $2 AND key = $3`, scope, route, key).
		Scan(&r.Scope, &r.Route, &r.Key, &r.BodyHash, &resp)
	if errors.Is(err, pgx.ErrNoRows) {
		return r, false, nil
	}
	if err != nil {
		return r, false, err
	}
	r.Response = json.RawMessage(resp)
	return r, true, nil
}

func (t requestTx) Put(ctx context.Context, rec *store.RequestRecord) error {
	_, err := t.q.Exec(ctx,
		`INSERT INTO request_keys (scope, route, key, body_hash, response_json)
		 VALUES ($1,$2,$3,$4,$5)`,
		rec.Scope, rec.Route, rec.Key, rec.BodyHash, string(rec.Response))
	if err != nil && isUnique(err, "") {
		return schema.Wrap(err, schema.CodeStateConflict, "request key conflict")
	}
	return err
}

// --- blob refs ------------------------------------------------------------

type blobRefTx struct{ *sqlTx }

func (t blobRefTx) Register(ctx context.Context, scope, runID, ref string) error {
	_, err := t.q.Exec(ctx,
		`INSERT INTO blob_refs (scope, run_id, ref, created_at)
		 VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING`,
		scope, runID, ref, time.Now())
	return err
}

func (t blobRefTx) HasForTask(ctx context.Context, scope, runID, ref string) (bool, error) {
	var n int
	err := t.q.QueryRow(ctx,
		`SELECT COUNT(1) FROM blob_refs b
		 JOIN runs r ON r.scope = b.scope AND r.id = b.run_id
		 WHERE b.scope = $1 AND b.ref = $2 AND r.task_id = (
		     SELECT task_id FROM runs WHERE scope = $3 AND id = $4)`,
		scope, ref, scope, runID).Scan(&n)
	return n > 0, err
}

// --- context manifests ----------------------------------------------------

type manifestTx struct{ *sqlTx }

func (t manifestTx) Insert(ctx context.Context, rec *store.ManifestRecord) error {
	_, err := t.q.Exec(ctx,
		`INSERT INTO context_manifests
		 (scope, run_id, turn, kind, model, context_start_seq, last_seq,
		  message_count, est_tokens, actual_input_tokens,
		  kept_user_texts, dropped_user_texts, strategy_version, created_at)
		 VALUES (`+dollars(1, 14)+`) ON CONFLICT DO NOTHING`,
		rec.Scope, rec.RunID, rec.Turn, rec.Kind, rec.Model,
		rec.ContextStartSeq, rec.LastSeq, rec.MessageCount, rec.EstTokens,
		rec.ActualInputTokens, rec.KeptUserTexts, rec.DroppedUserTexts,
		rec.StrategyVersion, rec.CreatedAt)
	return err
}

func (t manifestTx) ListByRun(ctx context.Context, scope, runID string) ([]store.ManifestRecord, error) {
	rows, err := t.q.Query(ctx,
		`SELECT turn, kind, model, context_start_seq, last_seq, message_count,
		        est_tokens, actual_input_tokens, kept_user_texts,
		        dropped_user_texts, strategy_version, created_at
		 FROM context_manifests WHERE scope = $1 AND run_id = $2
		 ORDER BY turn, kind`, scope, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.ManifestRecord
	for rows.Next() {
		var m store.ManifestRecord
		if err := rows.Scan(&m.Turn, &m.Kind, &m.Model,
			&m.ContextStartSeq, &m.LastSeq, &m.MessageCount,
			&m.EstTokens, &m.ActualInputTokens, &m.KeptUserTexts,
			&m.DroppedUserTexts, &m.StrategyVersion, &m.CreatedAt); err != nil {
			return nil, err
		}
		m.Scope, m.RunID = scope, runID
		out = append(out, m)
	}
	return out, rows.Err()
}

// --- resources --------------------------------------------------------------

type resourceTx struct{ *sqlTx }

const resourceCols = `scope, id, run_id, task_id, kind, pid, pgid,
	started_at_os, command, status, exit_code, log_path, read_offset,
	created_at, updated_at`

func (t resourceTx) scan(row interface{ Scan(...any) error }) (store.ResourceRecord, error) {
	var r store.ResourceRecord
	var exitCode *int32
	err := row.Scan(&r.Scope, &r.ID, &r.RunID, &r.TaskID, &r.Kind,
		&r.PID, &r.PGID, &r.StartedAtOS, &r.Command, &r.Status,
		&exitCode, &r.LogPath, &r.ReadOffset, &r.CreatedAt, &r.UpdatedAt)
	if err != nil {
		return r, err
	}
	if exitCode != nil {
		c := int(*exitCode)
		r.ExitCode = &c
	}
	return r, nil
}

func (t resourceTx) Insert(ctx context.Context, rec *store.ResourceRecord) error {
	var exit *int32
	if rec.ExitCode != nil {
		v := int32(*rec.ExitCode)
		exit = &v
	}
	_, err := t.q.Exec(ctx,
		`INSERT INTO resources (`+resourceCols+`)
		 VALUES (`+dollars(1, 15)+`) ON CONFLICT DO NOTHING`,
		rec.Scope, rec.ID, rec.RunID, rec.TaskID, rec.Kind,
		rec.PID, rec.PGID, rec.StartedAtOS, rec.Command, rec.Status,
		exit, rec.LogPath, rec.ReadOffset, rec.CreatedAt, rec.UpdatedAt)
	return err
}

func (t resourceTx) Get(ctx context.Context, scope, id string) (store.ResourceRecord, error) {
	r, err := t.scan(t.q.QueryRow(ctx,
		`SELECT `+resourceCols+` FROM resources WHERE scope = $1 AND id = $2`,
		scope, id))
	if err != nil {
		return r, mapErr(err, "resource "+id)
	}
	return r, nil
}

func (t resourceTx) Update(ctx context.Context, rec *store.ResourceRecord) error {
	var exit *int32
	if rec.ExitCode != nil {
		v := int32(*rec.ExitCode)
		exit = &v
	}
	tag, err := t.q.Exec(ctx,
		`UPDATE resources SET run_id=$1, task_id=$2, kind=$3, pid=$4, pgid=$5,
		   started_at_os=$6, command=$7, status=$8, exit_code=$9,
		   log_path=$10, read_offset=$11, created_at=$12, updated_at=$13
		 WHERE scope=$14 AND id=$15`,
		rec.RunID, rec.TaskID, rec.Kind, rec.PID, rec.PGID,
		rec.StartedAtOS, rec.Command, rec.Status, exit, rec.LogPath,
		rec.ReadOffset, rec.CreatedAt, rec.UpdatedAt,
		rec.Scope, rec.ID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return notFound("resource " + rec.ID)
	}
	return nil
}

func (t resourceTx) list(ctx context.Context, where string, args ...any) ([]store.ResourceRecord, error) {
	rows, err := t.q.Query(ctx,
		`SELECT `+resourceCols+` FROM resources WHERE `+where+` ORDER BY created_at, id`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.ResourceRecord
	for rows.Next() {
		r, err := t.scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (t resourceTx) ListByRun(ctx context.Context, scope, runID string, status []string) ([]store.ResourceRecord, error) {
	if len(status) == 0 {
		return t.list(ctx, `scope = $1 AND run_id = $2`, scope, runID)
	}
	args := append([]any{scope, runID}, inArgs(status)...)
	return t.list(ctx,
		`scope = $1 AND run_id = $2 AND status IN (`+dollars(3, len(status))+`)`, args...)
}

func (t resourceTx) ListByStatus(ctx context.Context, scope string, status []string) ([]store.ResourceRecord, error) {
	if len(status) == 0 {
		if scope == "" {
			return t.list(ctx, `TRUE`)
		}
		return t.list(ctx, `scope = $1`, scope)
	}
	if scope == "" {
		return t.list(ctx, `status IN (`+dollars(1, len(status))+`)`, inArgs(status)...)
	}
	args := append([]any{scope}, inArgs(status)...)
	return t.list(ctx,
		`scope = $1 AND status IN (`+dollars(2, len(status))+`)`, args...)
}

// --- memories ---------------------------------------------------------------

type memoryTx struct{ *sqlTx }

func (t memoryTx) Insert(ctx context.Context, rec *store.MemoryRecord) error {
	_, err := t.q.Exec(ctx,
		`INSERT INTO memories (scope, id, kind, content, source, created_at)
		 VALUES ($1,$2,$3,$4,$5,$6)`,
		rec.Scope, rec.ID, rec.Kind, rec.Content, rec.Source, rec.CreatedAt)
	return err
}

func (t memoryTx) Get(ctx context.Context, scope, id string) (store.MemoryRecord, error) {
	var r store.MemoryRecord
	err := t.q.QueryRow(ctx,
		`SELECT kind, content, source, created_at FROM memories
		 WHERE scope = $1 AND id = $2`, scope, id).
		Scan(&r.Kind, &r.Content, &r.Source, &r.CreatedAt)
	if err != nil {
		return r, mapErr(err, "memory "+id)
	}
	r.Scope, r.ID = scope, id
	return r, nil
}

func (t memoryTx) Delete(ctx context.Context, scope, id string) error {
	tag, err := t.q.Exec(ctx,
		`DELETE FROM memories WHERE scope = $1 AND id = $2`, scope, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return schema.Errorf(schema.CodeNotFound, "memory %s", id)
	}
	return nil
}

func (t memoryTx) List(ctx context.Context, scope, kind string) ([]store.MemoryRecord, error) {
	var rows pgx.Rows
	var err error
	if kind == "" {
		rows, err = t.q.Query(ctx,
			`SELECT id, kind, content, source, created_at FROM memories
			 WHERE scope = $1 ORDER BY created_at DESC, id DESC`, scope)
	} else {
		rows, err = t.q.Query(ctx,
			`SELECT id, kind, content, source, created_at FROM memories
			 WHERE scope = $1 AND kind = $2 ORDER BY created_at DESC, id DESC`,
			scope, kind)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.MemoryRecord
	for rows.Next() {
		var r store.MemoryRecord
		if err := rows.Scan(&r.ID, &r.Kind, &r.Content, &r.Source,
			&r.CreatedAt); err != nil {
			return nil, err
		}
		r.Scope = scope
		out = append(out, r)
	}
	return out, rows.Err()
}

// --- reconciliations --------------------------------------------------------

type reconciliationTx struct{ *sqlTx }

func (t reconciliationTx) Dedupe(ctx context.Context, rec *store.ReconciliationRecord) (store.ReconciliationRecord, bool, error) {
	if rec.RequestID == "" {
		return *rec, false, schema.Errorf(schema.CodeInvalidInput,
			"reconciliation request_id required")
	}
	if err := t.q.QueryRow(ctx,
		`SELECT COALESCE(MAX(seq), 0) + 1 FROM reconciliations
		 WHERE scope = $1 AND call_id = $2`, rec.Scope, rec.CallID).
		Scan(&rec.Seq); err != nil {
		return *rec, false, err
	}
	tag, err := t.q.Exec(ctx,
		`INSERT INTO reconciliations
		 (scope, call_id, seq, action, actor, note, source, request_id, created_at)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT DO NOTHING`,
		rec.Scope, rec.CallID, rec.Seq, rec.Action, rec.Actor, rec.Note,
		rec.Source, rec.RequestID, rec.CreatedAt)
	if err != nil {
		return *rec, false, err
	}
	if tag.RowsAffected() == 1 {
		return *rec, true, nil
	}
	var existing store.ReconciliationRecord
	err = t.q.QueryRow(ctx,
		`SELECT call_id, seq, action, actor, note, source, created_at
		 FROM reconciliations WHERE scope = $1 AND request_id = $2`,
		rec.Scope, rec.RequestID).
		Scan(&existing.CallID, &existing.Seq, &existing.Action, &existing.Actor,
			&existing.Note, &existing.Source, &existing.CreatedAt)
	if err != nil {
		return *rec, false, err
	}
	existing.Scope, existing.RequestID = rec.Scope, rec.RequestID
	return existing, false, nil
}

func (t reconciliationTx) List(ctx context.Context, scope, callID string) ([]store.ReconciliationRecord, error) {
	rows, err := t.q.Query(ctx,
		`SELECT seq, action, actor, note, source, request_id, created_at
		 FROM reconciliations WHERE scope = $1 AND call_id = $2
		 ORDER BY seq`, scope, callID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.ReconciliationRecord
	for rows.Next() {
		var r store.ReconciliationRecord
		if err := rows.Scan(&r.Seq, &r.Action, &r.Actor, &r.Note, &r.Source,
			&r.RequestID, &r.CreatedAt); err != nil {
			return nil, err
		}
		r.Scope, r.CallID = scope, callID
		out = append(out, r)
	}
	return out, rows.Err()
}
