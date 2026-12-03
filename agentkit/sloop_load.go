package agentkit

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/session"
)

// Recovery, resume and snapshot mechanics of the session loop:
// replaying the branch, answering pauses, and the snapshot records
// that cap cold-invoke replay cost.

func (r *srun) load(ctx context.Context) error {
	es, err := session.All(ctx, r.h)
	if err != nil {
		return err
	}
	path, err := session.Path(es, r.h.Leaf())
	if err != nil {
		return err
	}
	state, commitAt, hostAt := kernel.State{}, -1, -1
	claimed := map[string]bool{}
	var replayed []Commit
	start := 0
	// a snapshot and its commit are one batch: adopting them skips
	// folding every older commit (they only build channel state, which
	// the snapshot carries). Anything before them stays undecoded.
	if si := lastSnap(path); si > 0 && path[si-1].Type == recCommit.Name() {
		snap, err := recSnap.Decode(path[si])
		if err != nil {
			return err
		}
		c, err := recCommit.Decode(path[si-1])
		if err != nil {
			return err
		}
		state = kernel.State{}.With(fromWire(snap.State)...)
		r.step, r.commitID, r.pending, r.turn = c.Step, path[si-1].ID, c.Next, snap.Turn
		commitAt, start = si-1, si+1
	}
	for i := start; i < len(path); i++ {
		e := path[i]
		switch e.Type {
		case session.TurnStart.Name():
			r.turn = e.ID
		case session.TurnEnd.Name():
			r.turn = ""
		case session.Message.Name(), session.Compaction.Name():
			r.since[e.ID] = e
		case recCommit.Name():
			c, err := recCommit.Decode(e)
			if err != nil {
				return err
			}
			if r.a.cfg.commitObserver != nil {
				findCall := func(tcID string) (json.RawMessage, bool) {
					for j := i - 1; j >= 0; j-- {
						if path[j].Type != session.Message.Name() {
							continue
						}
						m, err := session.Message.Decode(path[j])
						if err != nil {
							continue
						}
						for _, ub := range m.Content {
							if ub.Type == schema.BlockToolUse && ub.ToolCallID == tcID {
								return ub.Input, true
							}
						}
					}
					return nil, false
				}
				for _, t := range c.Tasks {
					if cm, rerr := r.reconstructIn(t, findCall); rerr == nil {
						cm.Replay = true
						cm.EntryID = e.ID
						replayed = append(replayed, cm)
					}
				}
			}
			var ws []kernel.Write
			if c.Input {
				ws = fromWire(c.Writes)
			}
			for _, t := range c.Tasks {
				ws = append(ws, fromWire(r.results[t].Writes)...)
			}
			if state, err = state.Apply(r.a.channels, ws...); err != nil {
				return err
			}
			r.step, r.commitID, r.pending, commitAt = c.Step, e.ID, c.Next, i
			r.reset()
		case recResult.Name():
			res, err := recResult.Decode(e)
			if err != nil {
				return err
			}
			r.results[res.Task] = res
			delete(r.open, res.Task)
			for _, m := range res.Messages {
				claimed[m] = true
			}
		case recHost.Name():
			hr, err := recHost.Decode(e)
			if err != nil {
				return err
			}
			for _, id := range hr.Entries {
				claimed[id] = true
			}
			hostAt = i
		case recPause.Name():
			p, err := recPause.Decode(e)
			if err != nil {
				return err
			}
			r.pauses[p.Task] = append(r.pauses[p.Task], p)
		case recResume.Name():
			rs, err := recResume.Decode(e)
			if err != nil {
				return err
			}
			r.answer(rs)
		case recJournal.Name():
			j, err := recJournal.Decode(e)
			if err != nil {
				return err
			}
			r.journaled(j.Task, j.Key, j.Value)
		case recEffect.Name():
			ef, err := recEffect.Decode(e)
			if err != nil {
				return err
			}
			if ef.Abandoned {
				delete(r.open, ef.Task)
			} else {
				r.open[ef.Task] = ef.Info
			}
		case recReconcile.Name():
			rc, err := recReconcile.Decode(e)
			if err != nil {
				return err
			}
			r.reconcile[rc.Task] = &rc.Reconcile
			delete(r.open, rc.Task)
		}
	}
	// The committed conversation reaches the last commit — or a host
	// batch after it: a recHost exists only when its whole batch landed,
	// so extending the boundary there cannot admit a torn entry (a tear
	// always follows the batch, outside the boundary). Scheduler state
	// still rebuilds from commits alone.
	viewEnd := commitAt
	if hostAt > viewEnd {
		viewEnd = hostAt
	}
	if viewEnd >= 0 {
		v, err := session.BuildView(path[:viewEnd+1])
		if err != nil {
			return err
		}
		state = state.With(Messages.Set(v.Messages))
	}
	r.state = state
	if fn := r.a.cfg.commitObserver; fn != nil && len(replayed) > 0 {
		r.deliver(ctx, fn, replayed)
	}
	var orphans []session.Entry
	for id := range r.since {
		if !claimed[id] {
			orphans = append(orphans, session.ContextEdit.MustNew(session.ContextEditData{Target: id, Omit: true}))
		}
	}
	if len(orphans) > 0 && r.h.Access() == session.ReadWrite {
		return r.record(ctx, true, orphans...)
	}
	return nil
}

func (r *srun) answer(rs resumeRec) {
	if rs.Key != "" {
		if r.keyed[rs.Task] == nil {
			r.keyed[rs.Task] = map[string]json.RawMessage{}
		}
		r.keyed[rs.Task][rs.Key] = rs.Value
		return
	}
	r.ordered[rs.Task] = append(r.ordered[rs.Task], rs.Value)
}

func (r *srun) journaled(task, key string, v json.RawMessage) {
	if r.journal[task] == nil {
		r.journal[task] = map[string]json.RawMessage{}
	}
	r.journal[task][key] = v
}

// record appends es (and flushes in sync mode, or when always). Any
// staged entries go first: a step's last result rides along with the
// next append — most often its own commit — so the pair costs one
// transaction and one fsync instead of two. Batching never reorders
// the log: staging only happens once every task of the step finished,
// after which no task-internal record (journal, effect, pause) can
// precede it.
type pause struct {
	kernel.PendingInterrupt
	key string
}

// pending lists the pauses of the pending step that wait for an answer.
func (r *srun) pendingPauses() []pause {
	var out []pause
	for _, t := range r.pending {
		if _, done := r.results[t.ID]; done {
			continue
		}
		if info, ok := r.open[t.ID]; ok {
			val, _ := json.Marshal(map[string]any{"outcome_unknown": true, "effect": info})
			out = append(out, pause{PendingInterrupt: kernel.PendingInterrupt{ID: t.ID + "#unknown", Node: t.Node, TaskID: t.ID, Value: val, Unknown: true}})
			continue
		}
		ps := r.pauses[t.ID]
		if len(ps) == 0 {
			continue
		}
		p := ps[len(ps)-1]
		if p.Key != "" {
			if _, ok := r.keyed[t.ID][p.Key]; !ok {
				out = append(out, pause{PendingInterrupt: kernel.PendingInterrupt{ID: t.ID + "#" + p.Key, Node: t.Node, TaskID: t.ID, Value: p.Value}, key: p.Key})
			}
			continue
		}
		if len(r.ordered[t.ID]) <= p.Index {
			out = append(out, pause{PendingInterrupt: kernel.PendingInterrupt{ID: fmt.Sprintf("%s#%d", t.ID, p.Index), Node: t.Node, TaskID: t.ID, Value: p.Value}})
		}
	}
	return out
}

func interrupts(ps []pause) []kernel.PendingInterrupt {
	out := make([]kernel.PendingInterrupt, len(ps))
	for i, p := range ps {
		out[i] = p.PendingInterrupt
	}
	return out
}

// messageEntries turns writes into Message entries for their messages (a
// RemoveAll becomes an empty Compaction) and the other writes.
var snapEvery = 16

// lastSnap is the index of the path's last snapshot entry (-1: none).
func lastSnap(path []session.Entry) int {
	for i := len(path) - 1; i >= 0; i-- {
		if path[i].Type == recSnap.Name() {
			return i
		}
	}
	return -1
}

// snapWrites is the channel values a snapshot carries: every channel but
// the messages one (its entries are the log itself). Values are read per
// channel so the messages chain is never materialized for the snapshot.
func snapWrites(state kernel.State, defs []kernel.ChannelDef) []wireWrite {
	var out []wireWrite
	for _, d := range defs {
		if d.Name() == Messages.Name() {
			continue
		}
		if raw, ok := state.Raw(d.Name()); ok {
			out = append(out, wireWrite{Channel: d.Name(), Value: raw})
		}
	}
	return out
}

// schedule computes the next step's tasks (the kernel's rules): a task's
// Goto / Send replaces its edges, the routing node's successors come from
// the route on the new state, plain triggers are deduplicated, sends not.
