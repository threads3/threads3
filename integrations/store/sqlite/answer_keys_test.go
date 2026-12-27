package sqlite_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/x/serve"
)

func TestQueuedAnswerKeysTrackSharedLifecycle(t *testing.T) {
	db := openSessionDB(t)
	connect := func(scope string) *serve.SQLQueue {
		q, err := serve.NewSQLQueue(db, log.SQLite, scope)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { q.Close() })
		return q
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	q, reader, other := connect("answers"), connect("answers"), connect("Answers")
	const thread = "tenant/user/task"
	check := func(want ...string) {
		t.Helper()
		got, err := reader.QueuedAnswerKeys(ctx, thread)
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("got %v want %v error %v", got, want, err)
		}
	}
	enqueue := func(queue *serve.SQLQueue, id, name string, keys map[string]any) {
		t.Helper()
		if err := queue.Enqueue(ctx, serve.Task{ID: id, Agent: "tester", Thread: name, ResumeAnswers: keys}); err != nil {
			t.Fatal(err)
		}
	}
	enqueue(q, "a", thread, map[string]any{"second": map[string]any{"type": "edit", "args": "secret"}, "first": false})
	check("first", "second")
	lease, err := q.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	check("first", "second")
	enqueue(q, "b", thread, map[string]any{"first": "private response"})
	enqueue(q, "c", thread, map[string]any{})
	enqueue(q, "d", thread+"2", map[string]any{"other": true})
	enqueue(other, "e", thread, map[string]any{"other": true})
	if err := q.Enqueue(ctx, queueTask("f", thread)); err != nil {
		t.Fatal(err)
	}
	check("first", "second")
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
	check("first")
	if err := q.CancelTask(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	check()
}
