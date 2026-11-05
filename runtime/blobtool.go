package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"

	"github.com/threads3/framework/blob"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

const (
	// defaultInlineLimit is the text-block byte threshold for blob
	// offload.
	defaultInlineLimit = 16 << 10
	// offloadKeep is the head/tail size kept inline around the
	// omission marker.
	offloadKeep = 6 << 10
	// readBlobMaxLimit bounds a single read_blob page.
	readBlobMaxLimit = 16 << 10
)

// readBlobTool is the built-in read_only tool registered whenever
// Config.Blobs is set. It pages through offloaded tool output; a ref is
// only readable when it was registered by a run on the same task in the
// caller's scope (continued runs keep access).
func (e *Engine) readBlobTool() tool.Tool {
	return tool.Func(tool.Spec{
		Name: "read_blob", Version: "1",
		Effect:     tool.EffectReadOnly,
		Idempotent: true,
		Description: "Read a byte range of a blob produced by a large tool " +
			"result (ref form blob:sha256:…). offset_bytes/limit_bytes " +
			"page through it; limit_bytes is capped at 16384.",
		InputSchema: json.RawMessage(`{
			"type":"object",
			"properties":{
				"ref":{"type":"string"},
				"offset_bytes":{"type":"integer","minimum":0},
				"limit_bytes":{"type":"integer","minimum":1,"maximum":16384}
			},
			"required":["ref"],
			"additionalProperties":false
		}`),
	}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var a struct {
			Ref         string `json:"ref"`
			OffsetBytes int64  `json:"offset_bytes"`
			LimitBytes  int64  `json:"limit_bytes"`
		}
		if err := json.Unmarshal(c.Input, &a); err != nil {
			return tool.TextResult("bad input: "+err.Error(), true), nil
		}
		if a.Ref == "" {
			return tool.TextResult("ref required", true), nil
		}
		if a.OffsetBytes < 0 {
			return tool.TextResult("offset_bytes must be >= 0", true), nil
		}
		if a.LimitBytes <= 0 {
			a.LimitBytes = readBlobMaxLimit
		}
		if a.LimitBytes > readBlobMaxLimit {
			return tool.TextResult(
				fmt.Sprintf("limit_bytes must be <= %d", readBlobMaxLimit), true), nil
		}
		var allowed bool
		if err := e.readTx(ctx, func(tx store.Tx) error {
			var err error
			allowed, err = tx.BlobRefs().HasForTask(ctx, c.Scope, c.RunID, a.Ref)
			return err
		}); err != nil {
			return tool.Result{}, err
		}
		if !allowed {
			return tool.TextResult(
				"blob ref not registered for this task", true), nil
		}
		rc, err := e.cfg.Blobs.Open(a.Ref)
		if err != nil {
			return tool.TextResult("open blob: "+err.Error(), true), nil
		}
		defer rc.Close()
		var data []byte
		if ra, ok := rc.(io.ReaderAt); ok {
			data = make([]byte, a.LimitBytes)
			n, rerr := ra.ReadAt(data, a.OffsetBytes)
			data = data[:n]
			if rerr != nil && rerr != io.EOF {
				return tool.TextResult("read blob: "+rerr.Error(), true), nil
			}
		} else {
			if _, err := io.CopyN(io.Discard, rc, a.OffsetBytes); err != nil &&
				err != io.EOF {
				return tool.TextResult("read blob: "+err.Error(), true), nil
			}
			data, err = io.ReadAll(io.LimitReader(rc, a.LimitBytes))
			if err != nil {
				return tool.TextResult("read blob: "+err.Error(), true), nil
			}
		}
		// Rune-safe edges: drop partial UTF-8 at both ends.
		s := trimRuneEdges(string(data))
		total, _ := e.cfg.Blobs.Stat(a.Ref)
		return tool.TextResult(fmt.Sprintf("%s\n[read_blob offset=%d bytes=%d total=%d]",
			s, a.OffsetBytes, len(data), total), false), nil
	})
}

// trimRuneEdges drops partial UTF-8 sequences at both ends of s.
func trimRuneEdges(s string) string {
	start := 0
	for start < len(s) && !utf8.RuneStart(s[start]) {
		start++
	}
	end := len(s)
	for end > start && !utf8.ValidString(s[start:end]) {
		end--
	}
	return s[start:end]
}

// runeHead keeps the first n bytes of s without splitting a rune.
func runeHead(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// runeTail keeps the last n bytes of s without splitting a rune.
func runeTail(s string, n int) string {
	if len(s) <= n {
		return s
	}
	start := len(s) - n
	for start < len(s) && !utf8.RuneStart(s[start]) {
		start++
	}
	return s[start:]
}

// offloadResult writes oversized text blocks to the blob store and
// replaces them with head+marker+tail, returning the refs to register.
// It runs BEFORE the database transaction that persists the result.
func (e *Engine) offloadResult(ctx context.Context, res *tool.Result) []string {
	if e.cfg.Blobs == nil || res == nil {
		return nil
	}
	var refs []string
	for i, b := range res.Content {
		if b.Type != schema.BlockText || len(b.Text) <= e.cfg.InlineLimit {
			continue
		}
		ref, err := e.cfg.Blobs.Put(ctx, []byte(b.Text))
		if err != nil {
			e.log.Error("blob offload failed; keeping inline",
				"err", err)
			continue
		}
		head := runeHead(b.Text, offloadKeep)
		tail := runeTail(b.Text, offloadKeep)
		omitted := len(b.Text) - len(head) - len(tail)
		how := "use read_blob to page through it"
		if e.cfg.ResultsMount {
			how = "page through it with read_blob, or read_file / grep " + ResultsPrefix + strings.TrimPrefix(ref, blob.Prefix) + ".txt"
		}
		b.Text = fmt.Sprintf("%s\n[... %d bytes omitted; full output: %s — %s]\n%s",
			head, omitted, ref, how, tail)
		res.Content[i] = b
		refs = append(refs, ref)
	}
	return refs
}
