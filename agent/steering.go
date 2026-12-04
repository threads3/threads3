package agent

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
	"strings"
)

var inboxEntry = log.Register[schema.Message]("agent.inbox", func(m schema.Message) error {
	if m.Role != "" && m.Role != schema.RoleUser {
		return errors.New("inbox message must be user input")
	}
	if len(m.Content) == 0 {
		return errors.New("empty inbox message")
	}
	return nil
})

// Steer adds user guidance to an in-progress turn. When the thread is idle
// at its input wait, the messages instead answer that wait and start the next
// turn; call Continue afterwards. With MultitaskEnqueue, Steer waits for a
// busy turn to pause before writing; the default rejects a busy thread.
//
// Inbox entries are not model-visible directly. The next memoized model step
// copies unconsumed inbox entries to user messages in the same atomic batch
// as the assistant reply, after any pending tool results. A failed model call
// discards the copies, so steering is neither lost nor duplicated.
func (a *Agent) Steer(ctx context.Context, thread string, msgs ...schema.Message) error {
	if len(msgs) == 0 {
		return nil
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

	key, waiting, fresh, err := scanInputWait(ctx, h)
	if err != nil {
		closeH()
		return err
	}
	if waiting {
		raw, err := json.Marshal(msgs)
		if err != nil {
			closeH()
			return err
		}
		e, err := log.Resume.New(log.ResumeData{Key: key, Value: raw})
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
	if fresh {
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

func scanInputWait(ctx context.Context, h log.Handle) (key string, waiting, fresh bool, err error) {
	all, err := log.All(ctx, h)
	if err != nil {
		return "", false, false, err
	}
	path, err := log.Path(all, h.Leaf())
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
