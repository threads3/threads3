package runtime

import (
	"context"
	"github.com/threads3/framework/i18n"
	"io"

	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// offloadMin: image/document bytes from this size on are kept in the blob
// store, the message stores the ref (Deep Agents' binary offload) — a
// conversation with screenshots or PDFs no longer grows the run database
// by megabytes per message, and every reader still gets the bytes back.
const offloadMin = 64 << 10

// msgs is tx's message store with binary offload (Config.Blobs set):
// writes move large media into blobs, reads restore them.
func (e *Engine) msgs(tx store.Tx) store.MessageTx {
	if e.cfg.Blobs == nil {
		return tx.Messages()
	}
	return offloadMsgs{MessageTx: tx.Messages(), e: e}
}

type offloadMsgs struct {
	store.MessageTx
	e *Engine
}

func (o offloadMsgs) Append(ctx context.Context, rec *store.MessageRecord) error {
	cp := *rec
	cp.Message.Content = o.e.offloadBlocks(ctx, rec.Message.Content)
	return o.MessageTx.Append(ctx, &cp)
}

func (o offloadMsgs) AppendBlocks(ctx context.Context, scope, runID string, seq int64, blocks []schema.Block) error {
	return o.MessageTx.AppendBlocks(ctx, scope, runID, seq, o.e.offloadBlocks(ctx, blocks))
}

func (o offloadMsgs) List(ctx context.Context, scope, runID string) ([]store.MessageRecord, error) {
	return o.ListFrom(ctx, scope, runID, 0)
}

func (o offloadMsgs) ListFrom(ctx context.Context, scope, runID string, from int64) ([]store.MessageRecord, error) {
	ms, err := o.MessageTx.ListFrom(ctx, scope, runID, from)
	for i := range ms {
		ms[i].Message.Content = o.e.restoreBlocks(ms[i].Message.Content)
	}
	return ms, err
}

func media(b schema.Block) bool { return b.IsMedia() }

// offloadBlocks returns blocks with large media moved to the blob store
// (copy-on-write; a failed Put keeps the bytes inline).
func (e *Engine) offloadBlocks(ctx context.Context, bs []schema.Block) []schema.Block {
	var out []schema.Block
	for i, b := range bs {
		nb := b
		switch {
		case media(b) && len(b.Data) >= offloadMin:
			if ref, err := e.cfg.Blobs.Put(ctx, b.Data); err == nil {
				nb.Data, nb.Ref = nil, ref
			}
		case b.Type == schema.BlockToolResult && len(b.Content) > 0:
			nb.Content = e.offloadBlocks(ctx, b.Content)
		}
		if out == nil && !sameBlock(nb, b) {
			out = append([]schema.Block(nil), bs[:i]...)
		}
		if out != nil {
			out = append(out, nb)
		}
	}
	if out == nil {
		return bs
	}
	return out
}

// restoreBlocks reads offloaded media back; a blob that is gone becomes a
// short note (a provider would reject an empty image).
func (e *Engine) restoreBlocks(bs []schema.Block) []schema.Block {
	for i := range bs {
		b := &bs[i]
		if b.Type == schema.BlockToolResult && len(b.Content) > 0 {
			b.Content = e.restoreBlocks(b.Content)
			continue
		}
		if b.Ref == "" || len(b.Data) > 0 || !media(*b) {
			continue
		}
		if rc, err := e.cfg.Blobs.Open(b.Ref); err == nil {
			data, rerr := io.ReadAll(rc)
			rc.Close()
			if rerr == nil {
				b.Data = data
				continue
			}
		}
		*b = schema.Block{Type: schema.BlockText, Text: i18n.Sprintf("[attachment %s is no longer available: %s]", b.Name, b.Ref)}
	}
	return bs
}

func sameBlock(a, b schema.Block) bool {
	return a.Ref == b.Ref && len(a.Data) == len(b.Data) && len(a.Content) == len(b.Content) &&
		(len(a.Content) == 0 || &a.Content[0] == &b.Content[0])
}
