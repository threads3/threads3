package runtime

import (
	"context"
	"strings"

	"github.com/threads3/framework/internal/tokens"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
)

// chainCall is one model call over a definition's candidate chain: the
// primary (already resolved) and the fallback names after it.
type chainCall struct {
	names   []string    // candidate names, names[0] = the primary
	primary model.Model // names[0] resolved
	// onRefusal is the definition's OnRefusal ("fail": a refusal every
	// candidate gave fails with model_refused).
	onRefusal string
	// onDelta sees the stream events of every attempt (nil: none).
	onDelta func(model.StreamEvent)
	// onFallback is told when the call moves to the next candidate.
	onFallback func(from, to, reason string)
}

// chainResult is the reply and who gave it.
type chainResult struct {
	msg      *schema.Message
	used     model.Model
	usedName string
	// reason is why the primary did not answer ("" when it did).
	reason string
}

// callChain is the engine's model call, shared by agent turns and graph
// model nodes: each candidate gets the engine's retry policy; a fallback
// that cannot serve the request (unregistered, no tool use, media it does
// not accept, context too small) is skipped; a retryable failure or a
// capability_missing moves on, unless output already streamed; a refusal
// moves on while a usable candidate is left, and fails the call when
// onRefusal is "fail".
func (e *Engine) callChain(ctx context.Context, req *model.Request, c chainCall) (chainResult, error) {
	type candidate struct {
		name string
		m    model.Model
		skip string
	}
	est := tokens.Messages(req.Messages)
	cands := make([]candidate, 0, len(c.names))
	for i, n := range c.names {
		if i == 0 {
			cands = append(cands, candidate{name: n, m: c.primary})
			continue
		}
		cm, err := e.resolveModel(n)
		if err != nil {
			cands = append(cands, candidate{name: n, skip: err.Error()})
			continue
		}
		cands = append(cands, candidate{name: n, m: cm, skip: model.Unusable(cm, req, est)})
	}
	usableAfter := func(i int) bool {
		for _, cd := range cands[i+1:] {
			if cd.skip == "" {
				return true
			}
		}
		return false
	}
	res := chainResult{used: c.primary, usedName: c.names[0]}
	var callErr error
	var lastFailed string
	streamed := false
	for i, cd := range cands {
		if cd.skip != "" {
			lastFailed, res.reason = cd.name, cd.skip
			continue
		}
		if i > 0 && c.onFallback != nil {
			c.onFallback(lastFailed, cd.name, res.reason)
		}
		var got *schema.Message
		callErr = model.Retry(ctx, e.cfg.Retry, func(ctx context.Context) error {
			st, err := cd.m.Stream(ctx, req)
			if err != nil {
				return err
			}
			got, err = model.Collect(st, func(ev model.StreamEvent) {
				streamed = true
				if c.onDelta != nil {
					c.onDelta(ev)
				}
			})
			return err
		})
		if callErr == nil {
			res.msg, res.used, res.usedName = got, cd.m, cd.name
			if got != nil && got.StopReason == schema.StopRefusal && usableAfter(i) {
				lastFailed, res.reason = cd.name, "model refused"
				continue
			}
			break
		}
		if streamed || !model.Fallbackable(callErr) {
			break
		}
		lastFailed, res.reason = cd.name, callErr.Error()
	}
	if res.usedName == c.names[0] {
		res.reason = ""
	}
	switch {
	case res.msg != nil && res.msg.StopReason == schema.StopRefusal && c.onRefusal == "fail":
		return res, refusalErr(res.msg)
	case res.msg != nil:
		return res, nil
	case callErr == nil:
		callErr = schema.Errorf(schema.CodeInvalidOutput, "model returned no message")
	}
	return res, callErr
}

// recordFallback records a model.fallback event {from, to, reason}.
func (e *Engine) recordFallback(scope, taskID, runID, from, to, reason string) {
	e.recordEvent(&schema.Event{Scope: scope, TaskID: taskID, RunID: runID, Type: schema.EventModelFallback,
		Data: eventData(struct {
			From   string `json:"from"`
			To     string `json:"to"`
			Reason string `json:"reason"`
		}{from, to, reason})})
}

// refusalErr is the model_refused failure for a refusal reply.
func refusalErr(msg *schema.Message) error {
	var b strings.Builder
	for _, blk := range msg.Content {
		if blk.Type == schema.BlockText {
			b.WriteString(blk.Text)
		}
	}
	t := strings.TrimSpace(b.String())
	if r := []rune(t); len(r) > 200 {
		t = string(r[:200]) + "…"
	}
	if t == "" {
		return schema.Errorf(schema.CodeModelRefused, "the model refused to answer")
	}
	return schema.Errorf(schema.CodeModelRefused, "the model refused to answer: %s", t)
}
