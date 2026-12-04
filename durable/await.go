package durable

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/threads3/threads3/log"
)

// Await pauses until Resume writes an answer for key. prompt is JSON
// encoded into the await entry for the person or system answering it.
func Await[T any](c Ctx, key string, prompt any) (T, error) {
	var zero T
	if !c.valid() {
		return zero, systemf(errOutsideRun)
	}
	if key == "" {
		return zero, systemf(errors.New("durable: empty await key"))
	}
	if err := c.Err(); err != nil {
		return zero, systemf(err)
	}
	if err := c.ex.encounter(key, "await"); err != nil {
		return zero, err
	}
	var rawPrompt json.RawMessage
	if prompt != nil {
		raw, err := json.Marshal(prompt)
		if err != nil {
			return zero, systemf(fmt.Errorf("durable: await %q prompt: %w", key, err))
		}
		rawPrompt = raw
	}
	hist := c.ex.historyView()
	if a, ok := hist.awaits[key]; ok && !bytes.Equal(bytes.TrimSpace(a.Prompt), bytes.TrimSpace(rawPrompt)) {
		return zero, systemf(fmt.Errorf("%w: await %q prompt changed", ErrNondeterministic, key))
	}
	if raw, ok := hist.resumes[key]; ok {
		var v T
		if err := json.Unmarshal(raw, &v); err != nil {
			return zero, systemf(fmt.Errorf("durable: await %q answer: %w", key, err))
		}
		return v, nil
	}
	if a, ok := hist.awaits[key]; ok {
		panic(pauseSignal{pending: Pending{Key: key, Prompt: a.Prompt}})
	}
	e, err := log.Await.New(log.AwaitData{Key: key, Prompt: rawPrompt})
	if err != nil {
		return zero, systemf(err)
	}
	if err := c.ex.appendRecord(context.WithoutCancel(c), e, false); err != nil {
		return zero, err
	}
	panic(pauseSignal{pending: Pending{Key: key, Prompt: rawPrompt}})
}

// Resume writes answers for pending Await keys on thread. The batch is
// all-or-nothing: one unknown or already-answered key rejects every
// answer. Call Run again afterwards to continue execution.
func Resume(ctx context.Context, st log.Store, thread string, answers map[string]any) error {
	if len(answers) == 0 {
		return nil
	}
	h, err := st.Open(ctx, thread, log.ReadWrite)
	if err != nil {
		return err
	}
	keys := make([]string, 0, len(answers))
	for key := range answers {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	entries := make([]log.Entry, 0, len(keys))
	for _, key := range keys {
		raw, err := json.Marshal(answers[key])
		if err != nil {
			h.Close()
			return fmt.Errorf("durable: resume %q: %w", key, err)
		}
		e, err := log.Resume.New(log.ResumeData{Key: key, Value: raw})
		if err != nil {
			h.Close()
			return err
		}
		entries = append(entries, e)
	}
	if _, err := h.Append(ctx, entries...); err != nil {
		h.Close()
		return err
	}
	if err := h.Flush(ctx); err != nil {
		h.Close()
		return err
	}
	return h.Close()
}
