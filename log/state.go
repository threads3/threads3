package log

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"
)

// log is a handle's in-memory view of a session: the entries it has seen,
// indexed by id, and its leaf.
type log struct {
	entries []Entry
	byID    map[string]int
	hashes  map[string]string
	leaf    string
	moved   bool // leaf set by SetLeaf (reads no longer advance it)
}

func newLog() *log { return &log{byID: map[string]int{}, hashes: map[string]string{}} }

func (l *log) add(e Entry) {
	if e.PrevHash == "" && e.Parent != "" {
		e.PrevHash = l.hashes[e.Parent]
	}
	l.byID[e.ID] = len(l.entries)
	l.hashes[e.ID] = HashEntry(e)
	l.entries = append(l.entries, e)
	if !l.moved {
		l.leaf = e.ID
	}
}

func (l *log) get(id string) (Entry, bool) {
	i, ok := l.byID[id]
	if !ok {
		return Entry{}, false
	}
	return l.entries[i], true
}

func (l *log) setLeaf(id string) error {
	if id != "" {
		if _, ok := l.byID[id]; !ok {
			return fmt.Errorf("%w: no entry %q", ErrInvalid, id)
		}
	}
	l.leaf, l.moved = id, true
	return nil
}

func (l *log) read(from int64, n int) []Entry {
	if from < 0 {
		from = 0
	}
	if from >= int64(len(l.entries)) {
		return nil
	}
	rest := l.entries[from:]
	if n > 0 && n < len(rest) {
		rest = rest[:n]
	}
	return append([]Entry(nil), rest...)
}

// commit adds entries prepare returned; the leaf follows the last one.
func (l *log) commit(es []Entry) {
	l.moved = false
	for _, e := range es {
		l.add(e)
	}
}

// prepare validates es as the next entries of the log and fills in their
// ids, parents, sequence numbers and times; nothing is added.
func (l *log) prepare(es []Entry, now time.Time) ([]Entry, error) {
	pending := map[string]Entry{}
	get := func(id string) (Entry, bool) {
		if e, ok := pending[id]; ok {
			return e, true
		}
		return l.get(id)
	}
	leaf, seq := l.leaf, int64(len(l.entries))
	out := make([]Entry, 0, len(es))
	for _, e := range es {
		if e.Parent != "" && e.Parent != leaf {
			return nil, fmt.Errorf("%w: parent %q is not the leaf %q", ErrInvalid, e.Parent, leaf)
		}
		if err := validate(e); err != nil {
			return nil, err
		}
		var buf bytes.Buffer
		if err := json.Compact(&buf, e.Data); err != nil {
			return nil, fmt.Errorf("%w: %s entry: %v", ErrInvalid, e.Type, err)
		}
		e.Data = buf.Bytes()
		switch _, taken := get(e.ID); {
		case e.ID == "":
			for e.ID = newID(); ; e.ID = newID() {
				if _, taken := get(e.ID); !taken {
					break
				}
			}
		case !validIDRe.MatchString(e.ID):
			return nil, fmt.Errorf("%w: id %q", ErrInvalid, e.ID)
		case taken:
			return nil, fmt.Errorf("%w: duplicate id %q", ErrInvalid, e.ID)
		}
		e.Parent, e.Seq = leaf, seq
		e.PrevHash = ""
		if leaf != "" {
			e.PrevHash = l.hashes[leaf]
			if e.PrevHash == "" {
				if p, ok := pending[leaf]; ok {
					e.PrevHash = HashEntry(p)
				}
			}
		}
		if e.Time.IsZero() {
			e.Time = now
		}
		if err := checkRefs(e, get); err != nil {
			return nil, err
		}
		pending[e.ID] = e
		out = append(out, e)
		leaf, seq = e.ID, seq+1
	}
	return out, nil
}

// checkRefs checks the entries e refers to: edit and label targets exist,
// a compaction keeps an ancestor, a turn end closes an ancestor turn.
func checkRefs(e Entry, get func(string) (Entry, bool)) error {
	ancestor := func(id string) (Entry, bool) {
		for cur := e.Parent; cur != ""; {
			p, ok := get(cur)
			if !ok {
				return Entry{}, false
			}
			if p.ID == id {
				return p, true
			}
			cur = p.Parent
		}
		return Entry{}, false
	}
	exists := func(id string) error {
		if _, ok := get(id); !ok {
			return fmt.Errorf("%w: %s entry: no entry %q", ErrInvalid, e.Type, id)
		}
		return nil
	}
	switch e.Type {
	case ContextEdit.name:
		d, err := ContextEdit.Decode(e)
		if err != nil {
			return err
		}
		return exists(d.Target)
	case Label.name:
		d, err := Label.Decode(e)
		if err != nil {
			return err
		}
		return exists(d.Target)
	case Compaction.name:
		d, err := Compaction.Decode(e)
		if err != nil {
			return err
		}
		if d.FirstKept != "" {
			if _, ok := ancestor(d.FirstKept); !ok {
				return fmt.Errorf("%w: compaction keeps %q, not an earlier entry of its branch", ErrInvalid, d.FirstKept)
			}
		}
	case TurnEnd.name:
		d, err := TurnEnd.Decode(e)
		if err != nil {
			return err
		}
		if s, ok := ancestor(d.Start); !ok || s.Type != TurnStart.name {
			return fmt.Errorf("%w: turn end closes %q, not an earlier turn start of its branch", ErrInvalid, d.Start)
		}
	case Await.name:
		d, err := Await.Decode(e)
		if err != nil {
			return err
		}
		return checkAwaitRef(e, d, get)
	case Resume.name:
		d, err := Resume.Decode(e)
		if err != nil {
			return err
		}
		return checkResumeRef(e, d, get)
	case Effect.name:
		d, err := Effect.Decode(e)
		if err != nil {
			return err
		}
		if d.Phase == EffectPhaseFinished {
			return checkEffectFinishRef(e, d, get)
		}
	case Reconcile.name:
		d, err := Reconcile.Decode(e)
		if err != nil {
			return err
		}
		return checkReconcileRef(e, d, get)
	}
	return nil
}

func ancestorsOf(e Entry, get func(string) (Entry, bool), fn func(Entry) bool) {
	for cur := e.Parent; cur != ""; {
		p, ok := get(cur)
		if !ok || !fn(p) {
			return
		}
		cur = p.Parent
	}
}

func checkAwaitRef(e Entry, d AwaitData, get func(string) (Entry, bool)) error {
	duplicate := false
	ancestorsOf(e, get, func(p Entry) bool {
		if p.Type != Await.name {
			return true
		}
		a, err := Await.Decode(p)
		if err == nil && a.Key == d.Key {
			duplicate = true
			return false
		}
		return true
	})
	if duplicate {
		return fmt.Errorf("%w: await %q already exists on its branch", ErrInvalid, d.Key)
	}
	return nil
}

func checkResumeRef(e Entry, d ResumeData, get func(string) (Entry, bool)) error {
	answered, waiting := false, false
	ancestorsOf(e, get, func(p Entry) bool {
		switch p.Type {
		case Resume.name:
			r, err := Resume.Decode(p)
			if err == nil && r.Key == d.Key {
				answered = true
				return false
			}
		case Await.name:
			a, err := Await.Decode(p)
			if err == nil && a.Key == d.Key {
				waiting = true
				return false
			}
		}
		return true
	})
	switch {
	case answered:
		return fmt.Errorf("%w: resume answers %q twice", ErrInvalid, d.Key)
	case !waiting:
		return fmt.Errorf("%w: resume answers %q, not an earlier await of its branch", ErrInvalid, d.Key)
	}
	return nil
}

func checkEffectFinishRef(e Entry, d EffectData, get func(string) (Entry, bool)) error {
	started, closed, reconciled := false, false, false
	ancestorsOf(e, get, func(p Entry) bool {
		switch p.Type {
		case Reconcile.name:
			r, err := Reconcile.Decode(p)
			if err == nil && r.Key == d.Key {
				reconciled = true
				return false
			}
		case Effect.name:
			x, err := Effect.Decode(p)
			if err != nil || x.Key != d.Key {
				return true
			}
			started = x.Phase == EffectPhaseStarted
			closed = x.Phase == EffectPhaseFinished
			return false
		}
		return true
	})
	switch {
	case reconciled:
		return fmt.Errorf("%w: effect %q is already reconciled", ErrInvalid, d.Key)
	case closed:
		return fmt.Errorf("%w: effect %q is already finished", ErrInvalid, d.Key)
	case !started:
		return fmt.Errorf("%w: effect finish %q has no earlier start on its branch", ErrInvalid, d.Key)
	}
	return nil
}

func checkReconcileRef(e Entry, d ReconcileData, get func(string) (Entry, bool)) error {
	started, finished, reconciled := false, false, false
	startID := ""
	ancestorsOf(e, get, func(p Entry) bool {
		switch p.Type {
		case Reconcile.name:
			r, err := Reconcile.Decode(p)
			if err == nil && r.Key == d.Key {
				reconciled = true
				return false
			}
		case Effect.name:
			x, err := Effect.Decode(p)
			if err != nil || x.Key != d.Key {
				return true
			}
			started = x.Phase == EffectPhaseStarted
			finished = x.Phase == EffectPhaseFinished
			if started {
				startID = p.ID
			}
			return false
		}
		return true
	})
	switch {
	case reconciled:
		return fmt.Errorf("%w: effect %q is already reconciled", ErrInvalid, d.Key)
	case finished:
		return fmt.Errorf("%w: effect %q is finished, not outcome-unknown", ErrInvalid, d.Key)
	case !started:
		return fmt.Errorf("%w: reconcile answers %q, not an earlier effect start of its branch", ErrInvalid, d.Key)
	case d.EffectID != "" && d.EffectID != startID:
		return fmt.Errorf("%w: reconcile answers stale outcome %q of effect %q", ErrInvalid, d.EffectID, d.Key)
	}
	return nil
}

func newID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b[:])
}
