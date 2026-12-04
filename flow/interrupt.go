package flow

import (
	"context"
	"errors"
	"fmt"

	"github.com/threads3/threads3/durable"
)

// InterruptAs waits inside a node for a keyed external answer. ctx must be
// the context passed to the node; the wait is durable, so after Resume the
// node re-executes and this call returns the recorded answer.
func InterruptAs[T any](ctx context.Context, key string, prompt any) (T, error) {
	var zero T
	dc, ok := DurableContext(ctx)
	if !ok {
		return zero, errors.New("flow: interrupt outside a durable node")
	}
	return durable.Await[T](dc, key, prompt)
}

// Interrupt waits inside a node for a keyed external answer decoded as any.
func Interrupt(ctx context.Context, key string, prompt any) (any, error) {
	if key == "" {
		return nil, fmt.Errorf("flow: interrupt with empty key")
	}
	return InterruptAs[any](ctx, key, prompt)
}
