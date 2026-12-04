package durable

import (
	"encoding/json"
	"fmt"

	"github.com/threads3/threads3/log"
)

type effectHistory struct {
	Started    bool              `json:"started,omitempty"`
	Start      log.EffectData    `json:"start,omitempty"`
	Finished   bool              `json:"finished,omitempty"`
	Finish     log.EffectData    `json:"finish,omitempty"`
	Reconciled bool              `json:"reconciled,omitempty"`
	Reconcile  log.ReconcileData `json:"reconcile,omitempty"`
}

type history struct {
	steps    map[string]log.StepData
	awaits   map[string]log.AwaitData
	resumes  map[string]json.RawMessage
	effects  map[string]effectHistory
	versions map[string]log.VersionData
	children map[string]log.ChildData
	commits  int64
}

type snapshotState struct {
	Steps    map[string]log.StepData    `json:"steps,omitempty"`
	Awaits   map[string]log.AwaitData   `json:"awaits,omitempty"`
	Resumes  map[string]json.RawMessage `json:"resumes,omitempty"`
	Effects  map[string]effectHistory   `json:"effects,omitempty"`
	Versions map[string]log.VersionData `json:"versions,omitempty"`
	Children map[string]log.ChildData   `json:"children,omitempty"`
}

func newHistory() *history {
	return &history{
		steps: map[string]log.StepData{}, awaits: map[string]log.AwaitData{},
		resumes: map[string]json.RawMessage{}, effects: map[string]effectHistory{},
		versions: map[string]log.VersionData{}, children: map[string]log.ChildData{},
	}
}

func loadHistory(path []log.Entry) (*history, error) {
	h := newHistory()
	start := 0
	for i := len(path) - 1; i >= 0; i-- {
		e := path[i]
		if e.Type != log.Snapshot.Name() {
			continue
		}
		d, err := log.Snapshot.Decode(e)
		if err != nil {
			return nil, err
		}
		var st snapshotState
		if err := json.Unmarshal(d.State, &st); err != nil {
			return nil, fmt.Errorf("%w: durable snapshot %s: %v", log.ErrCorrupt, e.ID, err)
		}
		h.adoptSnapshot(st, d.Commit)
		start = i + 1
		break
	}
	for _, e := range path[start:] {
		if err := h.foldEntry(e); err != nil {
			return nil, err
		}
	}
	return h, nil
}

func (h *history) adoptSnapshot(st snapshotState, commit int64) {
	h.steps = orMap(st.Steps)
	h.awaits = orMap(st.Awaits)
	h.resumes = orMap(st.Resumes)
	h.effects = orMap(st.Effects)
	h.versions = orMap(st.Versions)
	h.children = orMap(st.Children)
	h.commits = commit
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
	for k, v := range h.steps {
		out.steps[k] = v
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

func (h *history) snapshotEntry() (log.Entry, error) {
	st := snapshotState{
		Steps: h.steps, Awaits: h.awaits, Resumes: h.resumes,
		Effects: h.effects, Versions: h.versions, Children: h.children,
	}
	raw, err := json.Marshal(st)
	if err != nil {
		return log.Entry{}, fmt.Errorf("durable: snapshot state: %w", err)
	}
	return log.Snapshot.New(log.SnapshotData{Commit: h.commits, State: raw})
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
		h.commits++
	case log.Reconcile.Name():
		d, err := log.Reconcile.Decode(e)
		if err != nil {
			return err
		}
		cur := h.effects[d.Key]
		cur.Reconciled, cur.Reconcile = true, d
		h.effects[d.Key] = cur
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
		h.commits++
	}
	return nil
}

func (h *history) kind(key string) string {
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
