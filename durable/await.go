package durable

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/threads3/threads3/internal/jsonnum"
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
	if a, ok := c.ex.awaitData(key); ok && !bytes.Equal(bytes.TrimSpace(a.Prompt), bytes.TrimSpace(rawPrompt)) {
		return zero, systemf(fmt.Errorf("%w: await %q prompt changed", ErrNondeterministic, key))
	}
	if raw, ok := c.ex.resumeData(key); ok {
		var v T
		if err := json.Unmarshal(raw, &v); err != nil {
			return zero, systemf(fmt.Errorf("durable: await %q answer: %w", key, err))
		}
		return v, nil
	}
	if a, ok := c.ex.awaitData(key); ok {
		panic(pauseSignal{pending: Pending{Key: key, Prompt: a.Prompt}})
	}
	e, err := log.Await.New(log.AwaitData{Key: key, Prompt: rawPrompt, Scope: c.scope})
	if err != nil {
		return zero, systemf(err)
	}
	if err := c.ex.appendRecord(context.WithoutCancel(c), e, false); err != nil {
		return zero, err
	}
	panic(pauseSignal{pending: Pending{Key: key, Prompt: rawPrompt}})
}

// canonicalJSONValue normalizes whitespace and object member order while
// preserving number spellings as json.Number. It deliberately does not decode
// numbers as float64: approval answers can carry exact tool arguments whose
// large integers must survive recovery unchanged.
func canonicalJSONValue(raw json.RawMessage) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, errors.New("trailing JSON data")
	}
	// Number canonicalization is semantic JSON equality, not float rounding:
	// 12.0, 1.2e1 and 12 are the same decimal value, and arbitrarily large
	// integer/exponent spellings compare without expanding their zero runs.
	// Signed zero remains distinct because decoding it into a float field is
	// observably different from positive zero.
	v = jsonnum.CanonicalNumbers(v)
	return json.Marshal(v)
}

// Resume writes answers for pending Await keys on thread. The batch is
// all-or-nothing: one unknown or conflictingly answered key rejects every new
// answer. Replaying an answer already present with exactly the same JSON value
// is a no-op rather than an error, so an at-least-once queue worker can retry
// after crashing between the durable write and its acknowledgement. Call Run
// again afterwards to continue execution.
func Resume(ctx context.Context, st log.Store, thread string, answers map[string]any) (err error) {
	if len(answers) == 0 {
		return nil
	}
	h, err := st.Open(ctx, thread, log.ReadWrite)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := h.Close(); err == nil && cerr != nil {
			err = cerr
		}
	}()

	// Resume is an imperative write outside workflow replay, so it must
	// inspect the current branch explicitly before appending. loadHistory gives
	// us the same branch-local await/answer index used by replay. Filtering
	// exact duplicate values here is what makes retry-after-crash safe without
	// weakening the important conflict case: a different answer for the same
	// await can never be rewritten.
	all, err := log.All(ctx, h)
	if err != nil {
		return err
	}
	path, err := log.Path(all, h.Leaf())
	if err != nil {
		return err
	}
	hist, _, err := loadHistory(path)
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
			return fmt.Errorf("durable: resume %q: %w", key, err)
		}
		if existing, answered := hist.resumes[key]; answered {
			// JSON object member order and whitespace are not meaningful answer
			// identity. A synchronous writer may store producer ordering while an
			// at-least-once queue retry carries a decoded copy in canonical map
			// order. Compare a UseNumber canonical form so those equivalent values
			// retry as no-ops without rounding large integers; nested value changes
			// still conflict below.
			existingCanonical, err := canonicalJSONValue(existing)
			if err != nil {
				return fmt.Errorf("%w: stored resume answer %q: %v", log.ErrCorrupt, key, err)
			}
			newCanonical, err := canonicalJSONValue(raw)
			if err != nil {
				return fmt.Errorf("durable: resume %q: %w", key, err)
			}
			if bytes.Equal(existingCanonical, newCanonical) {
				continue
			}
			return fmt.Errorf("%w: resume answers %q with a conflicting value", log.ErrInvalid, key)
		}
		if _, waiting := hist.awaits[key]; !waiting {
			return fmt.Errorf("%w: resume answers %q, not an earlier await of its branch", log.ErrInvalid, key)
		}
		e, err := log.Resume.New(log.ResumeData{Key: key, Value: raw})
		if err != nil {
			return err
		}
		entries = append(entries, e)
	}
	if len(entries) == 0 {
		return nil
	}
	if _, err := h.Append(ctx, entries...); err != nil {
		return err
	}
	return h.Flush(ctx)
}
