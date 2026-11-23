package checkpoint

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// encPrefix marks an encrypted value:
//   - "enc:v2:<base64>" binds storage context (thread, checkpoint, field/key) as AES-GCM AAD.
//   - "enc:v1:<base64>" is accepted on read for backwards compatibility (empty AAD).
const (
	encPrefixV1 = "enc:v1:"
	encPrefix   = "enc:v2:"
)

// Encrypted wraps s so that every channel value, task write and record a
// thread persists is sealed with AES-256-GCM under key (32 bytes) —
// LangGraph's EncryptedSerializer. Thread ids, checkpoint ids, steps and
// node names stay readable (they key the storage); a value that is not
// sealed is refused. The wrapper keeps s's capabilities (Committer,
// Locker, Pruner; StepCommitter for the savers that have it — storesaver
// with all four, checkpoint/sqlite with Pruner — other combinations drop
// it, which only costs the kernel its one-transaction steps).
func Encrypted(s Saver, key []byte) (Saver, error) {
	if len(key) != 32 {
		return nil, fmt.Errorf("checkpoint: encryption key must be 32 bytes, got %d", len(key))
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	e := &encSaver{s: s, aead: aead}
	c, isC := s.(Committer)
	l, isL := s.(Locker)
	p, isP := s.(Pruner)
	sc, isS := s.(StepCommitter)
	ec, el, ep, es := encCommitter{e, c}, encLocker{l}, encPruner{p}, encStepper{e, sc}
	switch {
	case isC && isL && isP && isS:
		return struct {
			*encSaver
			encCommitter
			encLocker
			encPruner
			encStepper
		}{e, ec, el, ep, es}, nil
	case isP && isS && !isC && !isL:
		return struct {
			*encSaver
			encPruner
			encStepper
		}{e, ep, es}, nil
	case isC && isL && isP:
		return struct {
			*encSaver
			encCommitter
			encLocker
			encPruner
		}{e, ec, el, ep}, nil
	case isC && isL:
		return struct {
			*encSaver
			encCommitter
			encLocker
		}{e, ec, el}, nil
	case isC && isP:
		return struct {
			*encSaver
			encCommitter
			encPruner
		}{e, ec, ep}, nil
	case isL && isP:
		return struct {
			*encSaver
			encLocker
			encPruner
		}{e, el, ep}, nil
	case isC:
		return struct {
			*encSaver
			encCommitter
		}{e, ec}, nil
	case isL:
		return struct {
			*encSaver
			encLocker
		}{e, el}, nil
	case isP:
		return struct {
			*encSaver
			encPruner
		}{e, ep}, nil
	}
	return e, nil
}

type encSaver struct {
	s    Saver
	aead cipher.AEAD
}

func aadBytes(parts ...string) []byte {
	return []byte("v2\x00" + strings.Join(parts, "\x00"))
}

func (e *encSaver) seal(v json.RawMessage, aad []byte) (json.RawMessage, error) {
	if v == nil {
		return nil, nil
	}
	nonce := make([]byte, e.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	out := e.aead.Seal(nonce, nonce, v, aad)
	return json.Marshal(encPrefix + base64.StdEncoding.EncodeToString(out))
}

func (e *encSaver) open(v json.RawMessage, aad []byte) (json.RawMessage, error) {
	var s string
	if len(v) == 0 {
		return v, nil
	}
	if v[0] != '"' || json.Unmarshal(v, &s) != nil {
		return nil, errors.New("checkpoint: value is not encrypted")
	}
	var b64 string
	var openAAD []byte
	switch {
	case strings.HasPrefix(s, encPrefix):
		b64 = strings.TrimPrefix(s, encPrefix)
		openAAD = aad
	case strings.HasPrefix(s, encPrefixV1):
		b64 = strings.TrimPrefix(s, encPrefixV1)
		openAAD = nil
	default:
		return nil, errors.New("checkpoint: value is not encrypted")
	}
	raw, err := base64.StdEncoding.DecodeString(b64)
	n := e.aead.NonceSize()
	if err != nil || len(raw) < n {
		return nil, errors.New("checkpoint: corrupt encrypted value")
	}
	plain, err := e.aead.Open(nil, raw[:n], raw[n:], openAAD)
	if err != nil {
		return nil, errors.New("checkpoint: cannot decrypt (wrong key or mismatched context)")
	}
	return plain, nil
}

func (e *encSaver) mapValues(m map[string]json.RawMessage, kind, threadID, cpID string, f func(json.RawMessage, []byte) (json.RawMessage, error)) (map[string]json.RawMessage, error) {
	if m == nil {
		return nil, nil
	}
	out := make(map[string]json.RawMessage, len(m))
	for k, v := range m {
		x, err := f(v, aadBytes(kind, threadID, cpID, k))
		if err != nil {
			return nil, err
		}
		out[k] = x
	}
	return out, nil
}

func (e *encSaver) checkpoint(cp Checkpoint, f func(json.RawMessage, []byte) (json.RawMessage, error)) (Checkpoint, error) {
	var err error
	if cp.Values, err = e.mapValues(cp.Values, "cp-val", cp.ThreadID, cp.ID, f); err != nil {
		return cp, err
	}
	if cp.Appended, err = e.mapValues(cp.Appended, "cp-app", cp.ThreadID, cp.ID, f); err != nil {
		return cp, err
	}
	next := make([]Task, len(cp.Next))
	for i, t := range cp.Next {
		ws := make([]Write, len(t.Writes))
		for j, w := range t.Writes {
			if w.Value, err = f(w.Value, aadBytes("cp-task", cp.ThreadID, cp.ID, t.ID, w.Channel)); err != nil {
				return cp, err
			}
			ws[j] = w
		}
		t.Writes = ws
		next[i] = t
	}
	if cp.Next != nil {
		cp.Next = next
	}
	return cp, nil
}

func recordAAD(threadID, checkpointID string, r Record) []byte {
	return aadBytes("rec", threadID, checkpointID, r.TaskID, r.Kind)
}

func (e *encSaver) Put(ctx context.Context, cp Checkpoint) error {
	sealed, err := e.checkpoint(cp, e.seal)
	if err != nil {
		return err
	}
	return e.s.Put(ctx, sealed)
}

func (e *encSaver) Get(ctx context.Context, threadID, id string) (*Checkpoint, error) {
	cp, err := e.s.Get(ctx, threadID, id)
	if err != nil {
		return nil, err
	}
	out, err := e.checkpoint(*cp, e.open)
	return &out, err
}

func (e *encSaver) List(ctx context.Context, threadID string, limit int) ([]Checkpoint, error) {
	cps, err := e.s.List(ctx, threadID, limit)
	if err != nil {
		return nil, err
	}
	for i := range cps {
		if cps[i], err = e.checkpoint(cps[i], e.open); err != nil {
			return nil, err
		}
	}
	return cps, nil
}

func (e *encSaver) PutRecord(ctx context.Context, threadID, checkpointID string, r Record) error {
	var err error
	if r.Data, err = e.seal(r.Data, recordAAD(threadID, checkpointID, r)); err != nil {
		return err
	}
	return e.s.PutRecord(ctx, threadID, checkpointID, r)
}

func (e *encSaver) Records(ctx context.Context, threadID, checkpointID string) ([]Record, error) {
	recs, err := e.s.Records(ctx, threadID, checkpointID)
	if err != nil {
		return nil, err
	}
	for i := range recs {
		if recs[i].Data, err = e.open(recs[i].Data, recordAAD(threadID, checkpointID, recs[i])); err != nil {
			return nil, err
		}
	}
	return recs, nil
}

// ThreadRecords implements ThreadRecorder (one read when s has it).
func (e *encSaver) ThreadRecords(ctx context.Context, threadID string) (map[string][]Record, error) {
	all, err := AllRecords(ctx, e.s, threadID)
	if err != nil {
		return nil, err
	}
	for cpID, recs := range all {
		for i := range recs {
			if recs[i].Data, err = e.open(recs[i].Data, recordAAD(threadID, cpID, recs[i])); err != nil {
				return nil, err
			}
		}
	}
	return all, nil
}

func (e *encSaver) DeleteThread(ctx context.Context, threadID string) error {
	return e.s.DeleteThread(ctx, threadID)
}

type encCommitter struct {
	e *encSaver
	c Committer
}

func (x encCommitter) PutRecordWith(ctx context.Context, threadID, checkpointID string, r Record, hooks []any) error {
	var err error
	if r.Data, err = x.e.seal(r.Data, recordAAD(threadID, checkpointID, r)); err != nil {
		return err
	}
	return x.c.PutRecordWith(ctx, threadID, checkpointID, r, hooks)
}

type encStepper struct {
	e  *encSaver
	sc StepCommitter
}

func (x encStepper) PutSteps(ctx context.Context, steps []StepWrite) error {
	out := make([]StepWrite, len(steps))
	for i, st := range steps {
		if st.Record != nil {
			r := *st.Record
			var err error
			if r.Data, err = x.e.seal(r.Data, recordAAD(st.ThreadID, st.CheckpointID, r)); err != nil {
				return err
			}
			st.Record = &r
		}
		if st.Next != nil {
			cp, err := x.e.checkpoint(*st.Next, x.e.seal)
			if err != nil {
				return err
			}
			st.Next = &cp
		}
		out[i] = st
	}
	return x.sc.PutSteps(ctx, out)
}

type encLocker struct{ l Locker }

func (x encLocker) LockThread(ctx context.Context, threadID string, wait bool) (context.Context, func(), error) {
	return x.l.LockThread(ctx, threadID, wait)
}

type encPruner struct{ p Pruner }

func (x encPruner) DeleteCheckpoints(ctx context.Context, threadID string, ids []string) error {
	return x.p.DeleteCheckpoints(ctx, threadID, ids)
}
