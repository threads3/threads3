package agent

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

var inboxEntry = log.Register("agent.inbox", validateInboxMessage)

func validateInboxMessage(m schema.Message) error {
	if m.Role != "" && m.Role != schema.RoleUser {
		return errors.New("inbox message must be user input")
	}
	if len(m.Content) == 0 {
		return errors.New("empty inbox message")
	}
	return nil
}

// Steer adds user guidance to an in-progress turn. When the thread is idle
// at its input wait, the messages instead answer that wait and start the next
// turn; call Continue afterwards. With MultitaskEnqueue, Steer waits for a
// busy turn to pause before writing; the default rejects a busy thread.
//
// Inbox entries are not model-visible directly. The next memoized model step
// copies unconsumed inbox entries to user messages in the same atomic batch
// as the assistant reply, after any pending tool results. A failed model call
// discards the copies, so steering is neither lost nor duplicated.
//
// A non-empty Message.ID is also the steering idempotency identity within the
// active branch of this thread. Repeating the same ID with the same role and
// content is a no-op, including when the first write already answered an input
// wait or was later copied into the model conversation; repeating it with
// different content is a state conflict. This gives transport clients a safe
// retry rule after outcome-unknown errors without making message text itself
// an identity. Empty IDs retain the historical non-idempotent behavior.
func (a *Agent) Steer(ctx context.Context, thread string, msgs ...schema.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	msgs, err := dedupeSteerMessages(msgs)
	if err != nil {
		return err
	}
	h, err := a.openSteerWrite(ctx, thread)
	if err != nil {
		return err
	}
	closed := false
	closeH := func() error {
		if closed {
			return nil
		}
		closed = true
		return h.Close()
	}
	defer closeH()

	scan, err := scanSteerInputWait(ctx, h)
	if err != nil {
		closeH()
		return err
	}
	msgs, err = filterSteeredMessages(msgs, scan.steered)
	if err != nil {
		closeH()
		return err
	}
	if len(msgs) == 0 {
		return closeH()
	}
	if scan.waiting {
		raw, err := json.Marshal(inputPayload{Messages: msgs, Steering: true})
		if err != nil {
			closeH()
			return err
		}
		e, err := log.Resume.New(log.ResumeData{Key: scan.key, Value: raw})
		if err == nil {
			_, err = h.Append(ctx, e)
		}
		if err == nil {
			err = h.Flush(ctx)
		}
		if cerr := closeH(); err == nil {
			err = cerr
		}
		return err
	}
	if scan.fresh {
		closeH()
		return schema.Errorf(schema.CodeStateConflict, "agent thread %s has no active turn to steer", thread)
	}
	entries := make([]log.Entry, 0, len(msgs))
	for _, m := range msgs {
		if m.Role == "" {
			m.Role = schema.RoleUser
		}
		e, err := inboxEntry.New(m)
		if err != nil {
			closeH()
			return err
		}
		entries = append(entries, e)
	}
	if _, err := h.Append(ctx, entries...); err != nil {
		closeH()
		return err
	}
	if err := h.Flush(ctx); err != nil {
		closeH()
		return err
	}
	return closeH()
}

func (a *Agent) openSteerWrite(ctx context.Context, thread string) (log.Handle, error) {
	for {
		h, err := a.store.Open(ctx, thread, log.ReadWrite)
		switch {
		case err == nil:
			return h, nil
		case errors.Is(err, log.ErrAlreadyOwned) && a.cfg.Multitask == durable.MultitaskEnqueue:
			t := time.NewTimer(25 * time.Millisecond)
			select {
			case <-ctx.Done():
				t.Stop()
				return nil, ctx.Err()
			case <-t.C:
			}
		default:
			return nil, err
		}
	}
}

// canonicalSteerMessage is the durable policy payload protected by a steering
// ID. Message metadata such as CreatedAt is deliberately outside the key: a
// transport retry may reconstruct timestamps, but it must never change the
// authoritative role or content bytes that the model will see.
func canonicalSteerMessage(m schema.Message) (string, error) {
	role := m.Role
	if role == "" {
		role = schema.RoleUser
	}
	content, err := json.Marshal(m.Content)
	if err != nil {
		return "", schema.Wrap(err, schema.CodeInvalidInput, "marshal steering message content")
	}
	return string(role) + "\x00" + string(content), nil
}

func dedupeSteerMessages(msgs []schema.Message) ([]schema.Message, error) {
	seen := map[string]string{}
	out := make([]schema.Message, 0, len(msgs))
	for _, m := range msgs {
		if m.ID == "" {
			out = append(out, m)
			continue
		}
		key, err := canonicalSteerMessage(m)
		if err != nil {
			return nil, err
		}
		if prior, ok := seen[m.ID]; ok {
			if prior != key {
				return nil, schema.Errorf(schema.CodeInvalidInput, "steering message id %q is repeated with different content", m.ID)
			}
			continue
		}
		seen[m.ID] = key
		out = append(out, m)
	}
	return out, nil
}

type steerIDState struct {
	payload  string
	conflict bool
}

func indexSteerMessage(index map[string]steerIDState, m schema.Message) error {
	if m.ID == "" {
		return nil
	}
	key, err := canonicalSteerMessage(m)
	if err != nil {
		return err
	}
	if prior, ok := index[m.ID]; ok {
		if !prior.conflict && prior.payload == key {
			return nil
		}
		// Historical logs predate steering idempotency and may already reuse an
		// ID. Keep scanning so unrelated fresh IDs remain usable; only reuse of
		// the ambiguous ID itself must fail closed.
		prior.conflict = true
		index[m.ID] = prior
		return nil
	}
	index[m.ID] = steerIDState{payload: key}
	return nil
}

func filterSteeredMessages(msgs []schema.Message, steered map[string]steerIDState) ([]schema.Message, error) {
	if len(steered) == 0 {
		return msgs, nil
	}
	out := make([]schema.Message, 0, len(msgs))
	for _, m := range msgs {
		if m.ID == "" {
			out = append(out, m)
			continue
		}
		key, err := canonicalSteerMessage(m)
		if err != nil {
			return nil, err
		}
		prior, ok := steered[m.ID]
		if !ok {
			out = append(out, m)
			continue
		}
		if prior.conflict || prior.payload != key {
			return nil, schema.Errorf(schema.CodeStateConflict, "steering message id %q is already used with different content", m.ID)
		}
	}
	return out, nil
}

type steerInputWaitScan struct {
	key     string
	waiting bool
	fresh   bool
	steered map[string]steerIDState
}

func scanSteerInputWait(ctx context.Context, h log.Handle) (steerInputWaitScan, error) {
	path, err := inputWaitPath(ctx, h)
	if err != nil {
		return steerInputWaitScan{}, err
	}
	return scanSteerPath(path)
}

func scanSteerPath(path []log.Entry) (steerInputWaitScan, error) {
	out := steerInputWaitScan{steered: map[string]steerIDState{}}
	resumed := map[string]bool{}
	execution := false
	var input string
	for _, e := range path {
		switch e.Type {
		case log.Step.Name(), log.Go.Name(), log.Effect.Name(), log.Child.Name():
			execution = true
		case inboxEntry.Name():
			m, derr := inboxEntry.Decode(e)
			if derr != nil {
				return out, derr
			}
			if err := indexSteerMessage(out.steered, m); err != nil {
				return out, err
			}
		case log.Await.Name():
			d, derr := log.Await.Decode(e)
			if derr != nil {
				return out, derr
			}
			if strings.HasPrefix(d.Key, inputPrefix) {
				input = d.Key
			}
		case log.Resume.Name():
			d, derr := log.Resume.Decode(e)
			if derr != nil {
				return out, derr
			}
			resumed[d.Key] = true
			if !strings.HasPrefix(d.Key, inputPrefix) {
				continue
			}
			// Only answers explicitly marked by Steer participate in steering
			// idempotency. Legacy bare-message input answers may carry unrelated
			// client message IDs and must not capture that key namespace.
			var payload inputPayload
			if json.Unmarshal(d.Value, &payload) != nil || !payload.Steering {
				continue
			}
			for _, m := range payload.Messages {
				if err := indexSteerMessage(out.steered, m); err != nil {
					return out, err
				}
			}
		}
	}
	out.key = input
	out.waiting = input != "" && !resumed[input]
	out.fresh = !execution
	return out, nil
}

func inputWaitPath(ctx context.Context, h log.Handle) ([]log.Entry, error) {
	all, err := log.All(ctx, h)
	if err != nil {
		return nil, err
	}
	return log.Path(all, h.Leaf())
}

// scanInputWait is the input-boundary projection used by ordinary invocations.
// It intentionally ignores steering idempotency indexes: historical duplicate
// IDs must not make an otherwise valid input wait unreadable when the caller is
// not using Steer.
func scanInputWait(ctx context.Context, h log.Handle) (key string, waiting, fresh bool, err error) {
	path, err := inputWaitPath(ctx, h)
	if err != nil {
		return "", false, false, err
	}
	resumed := map[string]bool{}
	execution := false
	var input string
	for _, e := range path {
		switch e.Type {
		case log.Step.Name(), log.Go.Name(), log.Effect.Name(), log.Child.Name():
			execution = true
		case log.Await.Name():
			d, derr := log.Await.Decode(e)
			if derr != nil {
				return "", false, false, derr
			}
			if strings.HasPrefix(d.Key, inputPrefix) {
				input = d.Key
			}
		case log.Resume.Name():
			d, derr := log.Resume.Decode(e)
			if derr != nil {
				return "", false, false, derr
			}
			resumed[d.Key] = true
		}
	}
	return input, input != "" && !resumed[input], !execution, nil
}
