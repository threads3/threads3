package agentkit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

const compatInputPrefix = "agentkit/input/"

func (a *Agent) compatRun(ctx context.Context, thread string, kcfg kernel.Config, emit func(kernel.Event) error) (durable.Result[struct{}], error) {
	durability := a.cfg.durable
	if kcfg.Durability != "" {
		durability = kcfg.Durability
	}
	if durability == "" {
		durability = kernel.DurabilitySync
	}
	multitask := durable.MultitaskEnqueue
	if a.cfg.multitask == kernel.MultitaskReject {
		multitask = durable.MultitaskReject
	}
	session := SessionID(thread)
	return durable.Run(ctx, a.cfg.sessions, session, func(c durable.Ctx) (struct{}, error) {
		return struct{}{}, a.compatLoop(c, thread, kcfg, emit)
	}, durable.WithDurability(durable.Durability(durability)), durable.WithMultitask(multitask), durable.WithMaxConcurrency(a.cfg.parallel))
}

func durableOpName(key string) string {
	if i := strings.LastIndexByte(key, '#'); i >= 0 {
		key = key[:i]
	}
	if i := strings.LastIndexByte(key, '/'); i >= 0 {
		return key[i+1:]
	}
	return key
}

func hideCompatOrphans(ctx context.Context, st log.Store, thread string) error {
	h, err := st.Open(ctx, SessionID(thread), log.ReadWrite)
	if errors.Is(err, log.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	defer h.Close()
	es, err := log.All(ctx, h)
	if err != nil {
		return err
	}
	path, err := log.Path(es, h.Leaf())
	if err != nil {
		return err
	}
	firstDurable := len(path)
	for i, e := range path {
		switch e.Type {
		case log.Step.Name(), log.Go.Name(), log.Await.Name(), log.Resume.Name(), log.Effect.Name(), log.Reconcile.Name(), log.Child.Name(), log.VersionChange.Name(), log.Snapshot.Name():
			firstDurable = i
		}
		if firstDurable != len(path) {
			break
		}
	}
	// A message is committed only when the batch-closing record after it
	// landed. Anything after the last such boundary is the unfinished part
	// of a step (or a torn host append), even when a legacy task result
	// claims it: a parallel sibling may still have prevented the commit.
	boundary := -1
	for i, e := range path {
		switch e.Type {
		case "agentkit.commit", recHost.Name():
			boundary = i
		case log.Step.Name():
			sd, err := log.Step.Decode(e)
			if err == nil && sd.Error == nil && durableOpName(sd.Key) == "input" {
				boundary = i
			}
		}
	}
	var edits []log.Entry
	for i, e := range path {
		if i <= boundary {
			continue
		}
		if e.Type == log.Message.Name() || e.Type == log.Compaction.Name() {
			edits = append(edits, log.ContextEdit.MustNew(log.ContextEditData{Target: e.ID, Omit: true}))
		}
	}
	if len(edits) == 0 {
		return nil
	}
	if _, err := h.Append(ctx, edits...); err != nil {
		return err
	}
	return h.Flush(ctx)
}

// hostChangesSinceLastInput scans backwards only as far as the previous
// input answer. AppendHost is the supported host-write path, so its marker
// is enough to detect host edits without loading the whole thread each turn.
func hostChangesSinceLastInput(ctx context.Context, st log.Store, thread string) (bool, error) {
	h, err := st.Open(ctx, SessionID(thread), log.ReadOnly)
	if errors.Is(err, log.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer h.Close()
	end := h.Len()
	chunk := int64(128)
	for end > 0 {
		n := min(chunk, end)
		start := end - n
		es, err := h.Read(ctx, start, int(n))
		if err != nil {
			return false, err
		}
		for i := len(es) - 1; i >= 0; i-- {
			e := es[i]
			if e.Type == recHost.Name() {
				return true, nil
			}
			if e.Type == log.Resume.Name() {
				r, err := log.Resume.Decode(e)
				if err == nil && strings.HasPrefix(r.Key, compatInputPrefix) {
					return false, nil
				}
			}
		}
		end = start
		chunk *= 2
	}
	return false, nil
}

// deliverCompatReplay reprojects committed observations from the log. A
// read-only scan is the replay channel: restarting the durable workflow near
// its current await must not re-drive user code just to notify observers.
func deliverCompatReplay(ctx context.Context, st log.Store, session, thread string, fn func(context.Context, Commit) error) error {
	if fn == nil {
		return nil
	}
	h, err := st.Open(ctx, session, log.ReadOnly)
	if errors.Is(err, log.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	defer h.Close()
	all, err := log.All(ctx, h)
	if err != nil {
		return err
	}
	path, err := log.Path(all, h.Leaf())
	if err != nil {
		return err
	}
	outcomes := map[string]legacyTaskOutcome{}
	for _, e := range path {
		if e.Type != log.Step.Name() {
			continue
		}
		sd, err := log.Step.Decode(e)
		if err != nil || sd.Error != nil || len(sd.Result) == 0 {
			continue
		}
		var out legacyTaskOutcome
		if err := json.Unmarshal(sd.Result, &out); err == nil && durableOpName(sd.Key) == "task-attempt" && out.TaskID != "" {
			outcomes[out.TaskID] = out
			continue
		}
		var meta compatCommitOutcome
		if err := json.Unmarshal(sd.Result, &meta); err != nil || durableOpName(sd.Key) != "commit" || meta.Preempted {
			continue
		}
		for _, id := range meta.Tasks {
			out, ok := outcomes[id]
			if !ok {
				continue
			}
			for _, cm := range out.Commits {
				cm.Thread = thread
				cm.EntryID = meta.CommitID
				cm.Replay = true
				if err := fn(ctx, cm); err != nil {
					EmitNote(ctx, Note{Middleware: "agentkit", Hook: "commit_observer", Note: err.Error()})
				}
			}
		}
	}
	return nil
}

type recordedTurnError struct{ message string }

func (e recordedTurnError) Error() string { return e.message }

func (e recordedTurnError) Is(target error) bool {
	return target != nil && target.Error() != "" && strings.Contains(e.message, target.Error())
}

func compatTurnErrorSince(ctx context.Context, st log.Store, session string, from int64, input int) error {
	h, err := st.Open(ctx, session, log.ReadOnly)
	if errors.Is(err, log.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	defer h.Close()
	es, err := h.Read(ctx, from, 0)
	if err != nil {
		return err
	}
	var turn *compatTurnError
	for _, e := range es {
		if e.Type != log.Step.Name() {
			continue
		}
		sd, err := log.Step.Decode(e)
		if err != nil || sd.Error != nil || len(sd.Result) == 0 || durableOpName(sd.Key) != "turn-error" {
			continue
		}
		var te compatTurnError
		if err := json.Unmarshal(sd.Result, &te); err == nil && (input < 0 || te.Input == input) {
			turn = &te
		}
	}
	if turn == nil {
		return nil
	}
	if turn.Recursion {
		return kernel.ErrRecursionLimit
	}
	if turn.InvalidUpdate {
		return kernel.ErrInvalidUpdate
	}
	if len(turn.Schema) != 0 {
		var se schema.Error
		if err := json.Unmarshal(turn.Schema, &se); err == nil {
			return &se
		}
	}
	return recordedTurnError{message: turn.Message}
}

func conversationMessages(ctx context.Context, st log.Store, thread string) ([]schema.Message, error) {
	h, err := st.Open(ctx, SessionID(thread), log.ReadOnly)
	if errors.Is(err, log.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer h.Close()
	view, err := log.Load(ctx, h)
	if err != nil {
		return nil, err
	}
	return view.Messages, nil
}

// sessionRunDurable is the durable execution backing Invoke. The workflow is
// persistent: user input is an external answer to the next input await, while
// approvals and outcome-unknown verdicts are answers to their own wait keys.
func (a *Agent) sessionRunDurable(ctx context.Context, kcfg kernel.Config, in *kernel.Input, emit func(kernel.Event) error) (*kernel.Result, error) {
	if err := in.Err(); err != nil {
		return nil, err
	}
	thread := kcfg.ThreadID
	session := SessionID(thread)
	if err := hideCompatOrphans(ctx, a.cfg.sessions, thread); err != nil {
		if errors.Is(err, log.ErrAlreadyOwned) {
			if a.cfg.multitask == kernel.MultitaskReject {
				return nil, fmt.Errorf("%w: %v", kernel.ErrThreadBusy, err)
			}
			// Enqueue mode waits in durable.Run below; the active owner already
			// hid orphans when it acquired the thread.
		} else {
			return nil, err
		}
	}
	startLen := int64(0)
	if info, err := a.cfg.sessions.Stat(ctx, session); err == nil {
		startLen = info.Entries
	} else if !errors.Is(err, log.ErrNotFound) {
		return nil, err
	}
	var recovered []Commit
	preAgent := a
	if a.cfg.commitObserver != nil {
		copyAgent := *a
		copyAgent.cfg.commitObserver = func(_ context.Context, cm Commit) error {
			recovered = append(recovered, cm)
			return nil
		}
		preAgent = &copyAgent
	}
	pre, err := preAgent.compatRun(ctx, thread, kcfg, emit)
	if err == nil {
		// Only after the writer lease has been acquired and released are
		// earlier commits known durable; a pre-lease read can expose another
		// writer's unflushed appends. Recovery's live commits are held back
		// so replayed older commits keep projection order.
		err = deliverCompatReplay(ctx, a.cfg.sessions, session, thread, a.cfg.commitObserver)
	}
	if err == nil {
		for _, cm := range recovered {
			if err := a.cfg.commitObserver(ctx, cm); err != nil {
				EmitNote(ctx, Note{Middleware: "agentkit", Hook: "commit_observer", Note: err.Error()})
			}
		}
	}
	if err != nil {
		if errors.Is(err, durable.ErrThreadBusy) {
			return nil, fmt.Errorf("%w: %v", kernel.ErrThreadBusy, err)
		}
		return nil, err
	}
	answers := map[string]any{}
	reconciles := map[string]kernel.Reconcile{}
	inputTurn := -1
	isValues := !in.IsContinue() && in.ResumedEach() == nil
	if _, single := in.Resumed(); single {
		isValues = false
	}
	if isValues {
		key := ""
		for _, p := range pre.Pending {
			if strings.HasPrefix(p.Key, compatInputPrefix) && !p.Unknown {
				key = p.Key
				break
			}
		}
		if key == "" {
			preempt := map[string]any{}
			for _, p := range pre.Pending {
				if !strings.HasPrefix(p.Key, compatInputPrefix) && !p.Unknown {
					preempt[p.Key] = preemptAnswer
				}
			}
			if len(preempt) == 0 {
				return nil, schemaStateConflict(thread)
			}
			if err := durable.Resume(ctx, a.cfg.sessions, session, preempt); err != nil {
				return nil, err
			}
			pre, err = a.compatRun(ctx, thread, kcfg, emit)
			if err != nil {
				return nil, err
			}
			for _, p := range pre.Pending {
				if strings.HasPrefix(p.Key, compatInputPrefix) && !p.Unknown {
					key = p.Key
					break
				}
			}
			if key == "" {
				return nil, schemaStateConflict(thread)
			}
		}
		if n, err := strconv.Atoi(strings.TrimPrefix(key, compatInputPrefix)); err == nil {
			inputTurn = n
		}
		writes := in.Writes()
		hostSync, err := hostChangesSinceLastInput(ctx, a.cfg.sessions, thread)
		if err != nil {
			return nil, err
		}
		if hostSync || key == compatInputPrefix+"0" {
			msgs, err := conversationMessages(ctx, a.cfg.sessions, thread)
			if err != nil {
				return nil, err
			}
			raw, err := json.Marshal(msgs)
			if err != nil {
				return nil, err
			}
			writes = append(append([]kernel.Write(nil), writes...), kernel.Write{Channel: hostSyncChannel, Value: raw})
		}
		answers[key] = toWire(writes)
	} else if !in.IsContinue() {
		pending := compatPending(pre.Pending)
		if len(pending) == 0 {
			return nil, fmt.Errorf("thread %q: %w", thread, kernel.ErrNoInterrupt)
		}
		if one, ok := in.Resumed(); ok {
			if len(pending) != 1 {
				return nil, fmt.Errorf("kernel: %d interrupts pending; use ResumeEach", len(pending))
			}
			if pending[0].Unknown {
				var rc kernel.Reconcile
				if err := json.Unmarshal(one, &rc); err != nil {
					return nil, fmt.Errorf("agentkit: reconcile answer: %w", err)
				}
				reconciles[pending[0].ID] = rc
			} else {
				answers[pending[0].ID] = json.RawMessage(one)
			}
		}
		for id, raw := range in.ResumedEach() {
			unknown := false
			for _, p := range pending {
				if p.ID == id {
					unknown = p.Unknown
					break
				}
			}
			if unknown {
				var rc kernel.Reconcile
				if err := json.Unmarshal(raw, &rc); err != nil {
					return nil, fmt.Errorf("agentkit: reconcile answer %q: %w", id, err)
				}
				reconciles[id] = rc
			} else {
				answers[id] = json.RawMessage(raw)
			}
		}
	}
	if len(answers) > 0 {
		if err := durable.Resume(ctx, a.cfg.sessions, session, answers); err != nil {
			return nil, err
		}
	}
	for key, rc := range reconciles {
		verdict := durable.Verdict{Applied: rc.Applied, Note: rc.Note}
		if rc.Applied {
			verdict.Result = durableToolOutcome{Result: tool.TextResult(strings.TrimSpace("This call was interrupted, and an operator confirmed it took effect. "+rc.Note), false)}
		}
		if err := durable.Reconcile(ctx, a.cfg.sessions, session, key, verdict); err != nil {
			return nil, err
		}
	}
	run := pre
	if len(answers) > 0 || len(reconciles) > 0 {
		run, err = a.compatRun(ctx, thread, kcfg, emit)
		if err != nil {
			return nil, err
		}
	}
	if err := compatTurnErrorSince(ctx, a.cfg.sessions, session, startLen, inputTurn); err != nil {
		return nil, err
	}
	state, err := a.compatState(ctx, session)
	if err != nil {
		return nil, err
	}
	interrupts := compatPending(run.Pending)
	if len(interrupts) > 0 && emit != nil {
		_ = emit(kernel.Event{Kind: kernel.EventInterrupt, Interrupts: interrupts})
	}
	return &kernel.Result{State: state, Interrupts: interrupts}, nil
}

// compatPendingReadOnly reconstructs open waits without driving the
// workflow. State is a read operation; observer redelivery belongs only to
// invocations that actually execute or resume the thread.
func compatPendingReadOnly(ctx context.Context, st log.Store, session string) ([]kernel.PendingInterrupt, error) {
	h, err := st.Open(ctx, session, log.ReadOnly)
	if err != nil {
		return nil, err
	}
	defer h.Close()
	all, err := log.All(ctx, h)
	if err != nil {
		return nil, err
	}
	path, err := log.Path(all, h.Leaf())
	if err != nil {
		return nil, err
	}
	awaits := map[string]json.RawMessage{}
	effects := map[string]json.RawMessage{}
	for _, e := range path {
		switch e.Type {
		case log.Await.Name():
			if d, err := log.Await.Decode(e); err == nil {
				awaits[d.Key] = d.Prompt
			}
		case log.Resume.Name():
			if d, err := log.Resume.Decode(e); err == nil {
				delete(awaits, d.Key)
			}
		case log.Effect.Name():
			if d, err := log.Effect.Decode(e); err == nil {
				if d.Phase == log.EffectPhaseStarted {
					effects[d.Key] = d.Info
				} else {
					delete(effects, d.Key)
				}
			}
		case log.Reconcile.Name():
			if d, err := log.Reconcile.Decode(e); err == nil {
				delete(effects, d.Key)
			}
		}
	}
	pending := make([]durable.Pending, 0, len(awaits)+len(effects))
	for key, prompt := range awaits {
		pending = append(pending, durable.Pending{Key: key, Prompt: prompt})
	}
	for key, info := range effects {
		pending = append(pending, durable.Pending{Key: key, Unknown: true, Effect: info})
	}
	slices.SortFunc(pending, func(a, b durable.Pending) int { return strings.Compare(a.Key, b.Key) })
	return compatPending(pending), nil
}

func schemaStateConflict(thread string) error {
	return fmt.Errorf("agentkit: thread %s is not waiting for input", thread)
}

func compatPending(ps []durable.Pending) []kernel.PendingInterrupt {
	out := make([]kernel.PendingInterrupt, 0, len(ps))
	for _, p := range ps {
		if strings.HasPrefix(p.Key, compatInputPrefix) && !p.Unknown {
			continue
		}
		it := kernel.PendingInterrupt{ID: p.Key, TaskID: strings.SplitN(p.Key, "#", 2)[0], Value: p.Prompt, Unknown: p.Unknown}
		if p.Unknown {
			it.Value = unknownInterruptValue(p.Effect)
		}
		out = append(out, it)
	}
	return out
}

func unknownInterruptValue(effect json.RawMessage) json.RawMessage {
	if len(effect) == 0 {
		return nil
	}
	raw, err := json.Marshal(map[string]json.RawMessage{"effect": effect})
	if err != nil {
		return nil
	}
	return raw
}

func (a *Agent) compatState(ctx context.Context, session string) (kernel.State, error) {
	h, err := a.cfg.sessions.Open(ctx, session, log.ReadOnly)
	if err != nil {
		return kernel.State{}, err
	}
	defer h.Close()
	all, err := log.All(ctx, h)
	if err != nil {
		return kernel.State{}, err
	}
	path, err := log.Path(all, h.Leaf())
	if err != nil {
		return kernel.State{}, err
	}
	view, err := log.BuildView(path)
	if err != nil {
		return kernel.State{}, err
	}
	state := kernel.State{}.With(Messages.Set(view.Messages))
	outcomes := map[string]legacyTaskOutcome{}
	apply := func(writes []kernel.Write) error {
		writes = slices.DeleteFunc(slices.Clone(writes), func(w kernel.Write) bool {
			return w.Channel == Messages.Name() || w.Channel == toolCallArg.Name() || w.Channel == hostSyncChannel
		})
		if len(writes) == 0 {
			return nil
		}
		var err error
		state, err = state.Apply(a.channels, writes...)
		return err
	}
	for _, e := range path {
		if e.Type != log.Step.Name() {
			continue
		}
		sd, err := log.Step.Decode(e)
		if err != nil || sd.Error != nil || len(sd.Result) == 0 {
			continue
		}
		var commit compatCommitOutcome
		if err := json.Unmarshal(sd.Result, &commit); err == nil && durableOpName(sd.Key) == "commit" && len(commit.Tasks) > 0 {
			if !commit.Preempted {
				var writes []kernel.Write
				for _, id := range commit.Tasks {
					out, ok := outcomes[id]
					if !ok {
						continue
					}
					writes = append(writes, out.Update...)
				}
				if err := apply(writes); err != nil {
					return kernel.State{}, err
				}
			}
			for _, id := range commit.Tasks {
				delete(outcomes, id)
			}
			continue
		}
		var out legacyTaskOutcome
		if err := json.Unmarshal(sd.Result, &out); err == nil && durableOpName(sd.Key) == "task-attempt" && out.TaskID != "" {
			outcomes[out.TaskID] = out
			continue
		}
		var input compatInputOutcome
		if err := json.Unmarshal(sd.Result, &input); err == nil && durableOpName(sd.Key) == "input" && len(input.Writes) > 0 {
			if err := apply(fromWire(input.Writes)); err != nil {
				return kernel.State{}, err
			}
		}
	}
	return state, nil
}
