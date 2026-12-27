package serve

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/threads3/threads3/durable"
)

type testResumeListing struct {
	Queue
	thread string
	keys   []string
	err    error
}

func (q *testResumeListing) QueuedAnswerKeys(_ context.Context, thread string) ([]string, error) {
	q.thread = thread
	return q.keys, q.err
}

func TestSubmittedAnswersProjection(t *testing.T) {
	s, calls := approvalTestServer(t)
	run := startApprovalPause(t, s.Handler(), "submitted")
	key := run.Result.Pending[0].Key
	// Only the reader uses this wrapper. Do not replace the live worker's queue.
	queue := &testResumeListing{Queue: NewMemoryQueue(2), keys: []string{"private-other-key", key, key}}
	reader, err := New(Config{Store: s.cfg.Store, Agents: s.cfg.Agents, Queue: queue, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	h := reader.Handler()
	check := func(want []string, failed bool) {
		t.Helper()
		w := get(t, h, "/v1/threads/submitted")
		var result struct {
			Submitted   []string          `json:"submitted_answers"`
			Unavailable bool              `json:"submitted_answers_unavailable"`
			Pending     []durable.Pending `json:"pending"`
		}
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &result) != nil || !reflect.DeepEqual(result.Submitted, want) || result.Unavailable != failed ||
			len(result.Pending) != 1 || result.Pending[0].Key != key || queue.thread != "submitted" || strings.Contains(w.Body.String(), "private-") {
			t.Fatalf("unexpected projection %d %s", w.Code, w.Body)
		}
	}
	check([]string{key}, false)
	queue.err = errors.New("private-database-error")
	check(nil, true)
	queue.err = nil
	queue.keys = nil
	check([]string{}, false)
	if calls.Load() != 0 {
		t.Fatal("a read should not resume an approval")
	}
}

func TestSubmittedAnswersExcludeReconciliation(t *testing.T) {
	q := &testResumeListing{keys: []string{"effect", "answer", "other"}}
	effect := durable.Pending{Key: "effect", Unknown: true}
	view := map[string]any{}
	projectSubmittedAnswers(t.Context(), q, "thread", []durable.Pending{effect}, view)
	if q.thread != "" || len(view) != 0 {
		t.Fatal("unknown effects should not trigger an answer lookup")
	}
	projectSubmittedAnswers(t.Context(), q, "thread", []durable.Pending{effect, {Key: "answer"}, {Key: "unanswered"}}, view)
	if !reflect.DeepEqual(view["submitted_answers"], []string{"answer"}) {
		t.Fatalf("unexpected keys %v", view)
	}
}
