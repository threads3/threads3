package durable

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/threads3/threads3/log"
)

type posRecord struct {
	Key  string
	Kind string
}

type effectHistory struct {
	Started    bool              `json:"started,omitempty"`
	Start      log.EffectData    `json:"start,omitempty"`
	Finished   bool              `json:"finished,omitempty"`
	Finish     log.EffectData    `json:"finish,omitempty"`
	Reconciled bool              `json:"reconciled,omitempty"`
	Reconcile  log.ReconcileData `json:"reconcile,omitempty"`
}

type history struct {
	steps     map[string]log.StepData
	gos       map[string]log.GoData
	awaits    map[string]log.AwaitData
	resumes   map[string]json.RawMessage
	effects   map[string]effectHistory
	versions  map[string]log.VersionData
	children  map[string]log.ChildData
	positions map[string]posRecord
	commits   int64
}

type snapshotState struct {
	Commit   int64                      `json:"commit,omitempty"`
	Steps    map[string]log.StepData    `json:"steps,omitempty"`
	Gos      map[string]log.GoData      `json:"gos,omitempty"`
	Awaits   map[string]log.AwaitData   `json:"awaits,omitempty"`
	Resumes  map[string]json.RawMessage `json:"resumes,omitempty"`
	Effects  map[string]effectHistory   `json:"effects,omitempty"`
	Versions map[string]log.VersionData `json:"versions,omitempty"`
	Children map[string]log.ChildData   `json:"children,omitempty"`
	Entries  []log.Entry                `json:"entries,omitempty"`
}

func newHistory() *history {
	return &history{
		steps: map[string]log.StepData{}, gos: map[string]log.GoData{}, awaits: map[string]log.AwaitData{},
		resumes: map[string]json.RawMessage{}, effects: map[string]effectHistory{},
		versions: map[string]log.VersionData{}, children: map[string]log.ChildData{}, positions: map[string]posRecord{},
	}
}

func loadHistory(path []log.Entry) (*history, []log.Entry, error) {
	h := newHistory()
	latestSnap := -1
	for i := len(path) - 1; i >= 0; i-- {
		if path[i].Type == log.Snapshot.Name() {
			latestSnap = i
			break
		}
	}
	start := 0
	if latestSnap >= 0 {
		type snap struct {
			st     snapshotState
			commit int64
		}
		var chain []snap
		fullBase := false
		for i := latestSnap; i >= 0; i-- {
			e := path[i]
			if e.Type != log.Snapshot.Name() {
				continue
			}
			d, err := log.Snapshot.Decode(e)
			if err != nil {
				return nil, nil, err
			}
			var st snapshotState
			if err := json.Unmarshal(d.State, &st); err != nil {
				return nil, nil, fmt.Errorf("%w: durable snapshot %s: %v", log.ErrCorrupt, e.ID, err)
			}
			chain = append([]snap{{st: st, commit: d.Commit}}, chain...)
			if len(st.Entries) == 0 {
				fullBase = true
				break
			}
		}
		for i, sp := range chain {
			if fullBase && i == 0 {
				h.adoptSnapshot(sp.st, sp.commit)
				continue
			}
			for _, e := range sp.st.Entries {
				if err := h.foldEntry(e); err != nil {
					return nil, nil, err
				}
			}
		}
		h.commits = chain[len(chain)-1].commit
		start = latestSnap + 1
	}
	var delta []log.Entry
	for _, e := range path[start:] {
		if err := h.foldEntry(e); err != nil {
			return nil, nil, err
		}
		if countsCommit(e) {
			delta = append(delta, e)
		}
	}
	return h, delta, nil
}

func (h *history) adoptSnapshot(st snapshotState, commit int64) {
	h.steps = orMap(st.Steps)
	h.gos = orMap(st.Gos)
	h.awaits = orMap(st.Awaits)
	h.resumes = orMap(st.Resumes)
	h.effects = orMap(st.Effects)
	h.versions = orMap(st.Versions)
	h.children = orMap(st.Children)
	h.commits = commit
	h.rebuildPositions()
}

func orMap[T any](m map[string]T) map[string]T {
	if m == nil {
		return map[string]T{}
	}
	return m
}

func (h *history) cloneShallow() *history {
	out := newHistory()
	out.commits = h.commits
	for k, v := range h.positions {
		out.positions[k] = v
	}
	for k, v := range h.steps {
		out.steps[k] = v
	}
	for k, v := range h.gos {
		out.gos[k] = v
	}
	for k, v := range h.awaits {
		out.awaits[k] = v
	}
	for k, v := range h.resumes {
		out.resumes[k] = v
	}
	for k, v := range h.effects {
		out.effects[k] = v
	}
	for k, v := range h.versions {
		out.versions[k] = v
	}
	for k, v := range h.children {
		out.children[k] = v
	}
	return out
}

func incrementalSnapshotEntry(commit int64, entries []log.Entry) (log.Entry, error) {
	st := snapshotState{Commit: commit, Entries: append([]log.Entry(nil), entries...)}
	raw, err := json.Marshal(st)
	if err != nil {
		return log.Entry{}, fmt.Errorf("durable: snapshot state: %w", err)
	}
	return log.Snapshot.New(log.SnapshotData{Commit: commit, State: raw})
}

func (h *history) foldEntry(e log.Entry) error {
	switch e.Type {
	case log.Step.Name():
		d, err := log.Step.Decode(e)
		if err != nil {
			return err
		}
		if _, dup := h.steps[d.Key]; dup {
			return fmt.Errorf("%w: duplicate durable step key %q", log.ErrCorrupt, d.Key)
		}
		h.steps[d.Key] = d
		h.indexPosition(d.Key, "step")
		h.commits++
	case log.Go.Name():
		d, err := log.Go.Decode(e)
		if err != nil {
			return err
		}
		if _, dup := h.gos[d.Key]; dup {
			return fmt.Errorf("%w: duplicate durable go key %q", log.ErrCorrupt, d.Key)
		}
		h.gos[d.Key] = d
		h.indexPosition(d.Key, "go")
		h.commits++
	case log.Await.Name():
		d, err := log.Await.Decode(e)
		if err != nil {
			return err
		}
		if _, dup := h.awaits[d.Key]; dup {
			return fmt.Errorf("%w: duplicate durable await key %q", log.ErrCorrupt, d.Key)
		}
		h.awaits[d.Key] = d
		h.commits++
	case log.Resume.Name():
		d, err := log.Resume.Decode(e)
		if err != nil {
			return err
		}
		if _, dup := h.resumes[d.Key]; dup {
			return fmt.Errorf("%w: duplicate durable resume key %q", log.ErrCorrupt, d.Key)
		}
		h.resumes[d.Key] = d.Value
		h.commits++
	case log.Effect.Name():
		d, err := log.Effect.Decode(e)
		if err != nil {
			return err
		}
		if d.Phase == log.EffectPhaseStarted {
			h.effects[d.Key] = effectHistory{Started: true, Start: d}
		} else {
			cur := h.effects[d.Key]
			cur.Started, cur.Finished, cur.Finish = true, true, d
			h.effects[d.Key] = cur
		}
		h.indexPosition(d.Key, "effect")
		h.commits++
	case log.Reconcile.Name():
		d, err := log.Reconcile.Decode(e)
		if err != nil {
			return err
		}
		cur := h.effects[d.Key]
		cur.Reconciled, cur.Reconcile = true, d
		h.effects[d.Key] = cur
		h.indexPosition(d.Key, "effect")
		h.commits++
	case log.VersionChange.Name():
		d, err := log.VersionChange.Decode(e)
		if err != nil {
			return err
		}
		if _, dup := h.versions[d.ChangeID]; dup {
			return fmt.Errorf("%w: duplicate durable version change %q", log.ErrCorrupt, d.ChangeID)
		}
		h.versions[d.ChangeID] = d
		h.commits++
	case log.Child.Name():
		d, err := log.Child.Decode(e)
		if err != nil {
			return err
		}
		if _, dup := h.children[d.Key]; dup {
			return fmt.Errorf("%w: duplicate durable child key %q", log.ErrCorrupt, d.Key)
		}
		h.children[d.Key] = d
		h.indexPosition(d.Key, "child")
		h.commits++
	}
	return nil
}

func keyPosition(key string) (string, bool) {
	i := strings.LastIndexByte(key, '#')
	if i < 0 || i+1 == len(key) {
		return "", false
	}
	for _, r := range key[i+1:] {
		if r < '0' || r > '9' {
			return "", false
		}
	}
	base := key[:i]
	scope := ""
	if j := strings.LastIndexByte(base, '/'); j >= 0 {
		scope = base[:j]
	}
	return scope + "/#" + key[i+1:], true
}

func (h *history) indexPosition(key, kind string) {
	pos, ok := keyPosition(key)
	if ok {
		h.positions[pos] = posRecord{Key: key, Kind: kind}
	}
}

func (h *history) rebuildPositions() {
	h.positions = map[string]posRecord{}
	for key := range h.gos {
		h.indexPosition(key, "go")
	}
	for key := range h.steps {
		h.indexPosition(key, "step")
	}
	for key := range h.effects {
		h.indexPosition(key, "effect")
	}
	for key := range h.children {
		h.indexPosition(key, "child")
	}
}

func (h *history) kind(key string) string {
	if _, ok := h.gos[key]; ok {
		return "go"
	}
	if _, ok := h.children[key]; ok {
		return "child"
	}
	if _, ok := h.steps[key]; ok {
		return "step"
	}
	if _, ok := h.effects[key]; ok {
		return "effect"
	}
	if _, ok := h.awaits[key]; ok {
		return "await"
	}
	if _, ok := h.resumes[key]; ok {
		return "await"
	}
	return ""
}

func (h *history) keys() map[string]string {
	out := map[string]string{}
	for k := range h.gos {
		out[k] = "go"
	}
	for k := range h.steps {
		out[k] = "step"
	}
	for k := range h.effects {
		out[k] = "effect"
	}
	for k := range h.awaits {
		out[k] = "await"
	}
	for k := range h.versions {
		out["version:"+k] = "version"
	}
	for k := range h.children {
		out[k] = "child"
	}
	return out
}
