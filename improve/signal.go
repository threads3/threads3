// Package improve turns explicit feedback, failures and evaluation results
// into reviewed, versioned asset updates. Its runs are durable: collection,
// proposal, evaluation and publication are memoized in a thread log so an
// interrupted run can resume rather than repeat externally visible work.
package improve

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
	"unicode"

	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

// Signal kinds consumed by the built-in attribution and optimizers.
const (
	SignalPositive         = "positive_feedback"
	SignalNegative         = "negative_feedback"
	SignalApprovalRejected = "approval_rejected"
	SignalToolError        = "tool_error"
	SignalGuardrailFailed  = "guardrail_failed"
	SignalEvalFailed       = "eval_failed"
	SignalCostExceeded     = "cost_exceeded"
	SignalLatencyExceeded  = "latency_exceeded"
	SignalTrainFeedback    = "train_feedback"
)

// Signal is one piece of feedback evidence. Explicit host feedback is
// recorded in a thread as a SignalEntry; CollectSignals also derives
// lower-confidence failure signals from tool-result entries in the log.
type Signal struct {
	Kind   string    `json:"kind"`
	Thread string    `json:"thread,omitempty"`
	Entry  string    `json:"entry,omitempty"`
	Time   time.Time `json:"time"`
	Weight float64   `json:"weight"`
	Text   string    `json:"text,omitempty"`
	Tool   string    `json:"tool,omitempty"`
	Asset  string    `json:"asset,omitempty"` // kind/name override supplied by the host
}

func validateSignal(s Signal) error {
	if strings.TrimSpace(s.Kind) == "" {
		return errors.New("signal kind is empty")
	}
	if s.Weight <= 0 || math.IsNaN(s.Weight) || math.IsInf(s.Weight, 0) {
		return errors.New("signal weight must be positive")
	}
	if len(s.Text) > 32*1024 {
		return errors.New("signal text exceeds 32 KiB")
	}
	for what, v := range map[string]string{"kind": s.Kind, "thread": s.Thread, "entry": s.Entry, "tool": s.Tool, "asset": s.Asset} {
		if len(v) > 512 {
			return errors.New("signal " + what + " exceeds 512 bytes")
		}
		for _, r := range v {
			if unicode.IsControl(r) {
				return errors.New("signal " + what + " contains a control character")
			}
		}
	}
	if s.Asset != "" {
		parts := strings.SplitN(s.Asset, "/", 2)
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			return errors.New("signal asset must be kind/name")
		}
	}
	return nil
}

// SignalEntry is the log entry type hosts use for explicit feedback,
// training feedback and evaluation-derived failure evidence.
var SignalEntry = log.Register("improve.signal", validateSignal)

// AppendSignal appends an explicit feedback signal to h. Time defaults to
// the current wall clock; Weight defaults to 1.
func AppendSignal(ctx context.Context, h log.Handle, s Signal) error {
	if s.Thread == "" {
		s.Thread = h.Header().ID
	}
	if s.Time.IsZero() {
		s.Time = time.Now()
	}
	if s.Weight == 0 {
		s.Weight = 1
	}
	e, err := SignalEntry.New(s)
	if err != nil {
		return err
	}
	if _, err := h.Append(ctx, e); err != nil {
		return err
	}
	return h.Flush(ctx)
}

// CollectSignals derives signals from branch entries. Explicit improve.signal
// entries keep their weight; tool errors and approval rejections are inferred
// from message entries. since is inclusive and zero means no time cutoff.
func CollectSignals(entries []log.Entry, since time.Time) []Signal {
	toolNames := map[string]string{}
	var out []Signal
	for _, e := range entries {
		if !since.IsZero() && e.Time.Before(since) {
			continue
		}
		if SignalEntry.Is(e) {
			s, err := SignalEntry.Decode(e)
			if err == nil {
				if s.Time.IsZero() {
					s.Time = e.Time
				}
				if s.Weight == 0 {
					s.Weight = 1
				}
				if s.Entry == "" {
					s.Entry = e.ID
				}
				out = append(out, s)
			}
			continue
		}
		if !log.Message.Is(e) {
			continue
		}
		msg, err := log.Message.Decode(e)
		if err != nil {
			continue
		}
		for _, b := range msg.Content {
			if b.Type == schema.BlockToolUse {
				toolNames[b.ToolCallID] = b.ToolName
			}
		}
		for _, b := range msg.Content {
			if b.Type != schema.BlockToolResult || !b.IsError {
				continue
			}
			text := strings.TrimSpace(schema.Text(b.Content))
			kind := SignalToolError
			weight := 1.0
			if strings.HasPrefix(strings.ToLower(text), "tool call rejected") {
				kind = SignalApprovalRejected
				weight = 2
			}
			toolName := b.ToolName
			if toolName == "" {
				toolName = toolNames[b.ToolCallID]
			}
			out = append(out, Signal{
				Kind:   kind,
				Thread: "",
				Entry:  e.ID,
				Time:   e.Time,
				Weight: weight,
				Text:   text,
				Tool:   toolName,
			})
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if !out[i].Time.Equal(out[j].Time) {
			return out[i].Time.Before(out[j].Time)
		}
		return out[i].Entry < out[j].Entry
	})
	return out
}

// CollectThread is CollectSignals for one known thread id.
func CollectThread(thread string, entries []log.Entry, since time.Time) []Signal {
	signals := CollectSignals(entries, since)
	for i := range signals {
		if signals[i].Thread == "" {
			signals[i].Thread = thread
		}
	}
	return signals
}

func readBranch(ctx context.Context, h log.Handle) ([]log.Entry, error) {
	entries, err := log.All(ctx, h)
	if err != nil {
		return nil, err
	}
	return log.Path(entries, h.Leaf())
}

// Collect scans store for threads whose metadata names agent (an empty agent
// scans all threads), projects their active branches, and returns both the
// signals and the trajectories they came from. It is read-only.
func Collect(ctx context.Context, store log.Store, agent string, since time.Time) ([]Signal, map[string][]log.Entry, error) {
	if store == nil {
		return nil, nil, errors.New("improve: nil log store")
	}
	infos, err := store.List(ctx)
	if err != nil {
		return nil, nil, err
	}
	var signals []Signal
	trajs := map[string][]log.Entry{}
	for _, info := range infos {
		if agent != "" && info.Header.Meta["agent"] != agent {
			continue
		}
		h, err := store.Open(ctx, info.Header.ID, log.ReadOnly)
		if err != nil {
			return nil, nil, fmt.Errorf("open thread %s: %w", info.Header.ID, err)
		}
		branch, err := readBranch(ctx, h)
		cerr := h.Close()
		if err != nil {
			return nil, nil, fmt.Errorf("read thread %s: %w", info.Header.ID, err)
		}
		if cerr != nil {
			return nil, nil, fmt.Errorf("close thread %s: %w", info.Header.ID, cerr)
		}
		ss := CollectThread(info.Header.ID, branch, since)
		if len(ss) != 0 {
			signals = append(signals, ss...)
			trajs[info.Header.ID] = branch
		}
	}
	sort.SliceStable(signals, func(i, j int) bool {
		if !signals[i].Time.Equal(signals[j].Time) {
			return signals[i].Time.Before(signals[j].Time)
		}
		if signals[i].Thread != signals[j].Thread {
			return signals[i].Thread < signals[j].Thread
		}
		return signals[i].Entry < signals[j].Entry
	})
	return signals, trajs, nil
}
