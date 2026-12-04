package flow

import (
	"context"

	"github.com/threads3/threads3/durable"
)

// DurableContext returns the durable operation context of a node. Use it
// for durable.Effect or other nested durable operations inside the node.
func DurableContext(ctx context.Context) (durable.Ctx, bool) {
	return durable.FromContext(ctx)
}
