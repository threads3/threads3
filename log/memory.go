package log

import (
	"context"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"
)

// NewMemory returns an in-process Store (lost when the process exits):
// tests, ephemeral agents, and caches in front of durable stores.
func NewMemory() Store { return &memStore{sessions: map[string]*memSession{}} }

type memStore struct {
	mu       sync.Mutex
	sessions map[string]*memSession
}

type memSession struct {
	header  Header
	entries []Entry
	owned   bool
	updated time.Time
}

func (s *memStore) Create(ctx context.Context, h Header) (Handle, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h, err := newHeader(h)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.sessions[h.ID]; ok {
		return nil, ErrExists
	}
	ms := &memSession{header: h, owned: true, updated: h.Created}
	s.sessions[h.ID] = ms
	return &memHandle{st: s, ms: ms, access: ReadWrite, log: newLog()}, nil
}

func (s *memStore) Open(ctx context.Context, id string, access Access) (Handle, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ms, ok := s.sessions[id]
	if !ok {
		return nil, ErrNotFound
	}
	if access == ReadWrite {
		if ms.owned {
			return nil, ErrAlreadyOwned
		}
		ms.owned = true
	}
	h := &memHandle{st: s, ms: ms, access: access, log: newLog()}
	h.sync()
	return h, nil
}

// ReadEntries implements RangeReader without copying the session into a
// per-reader handle. The memory store itself is still volatile; this method
// only removes the additional per-subscriber slice of every Entry.
func (s *memStore) ReadEntries(ctx context.Context, id string, from int64, n int) ([]Entry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if from < 0 {
		from = 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ms, ok := s.sessions[id]
	if !ok {
		return nil, ErrNotFound
	}
	if from >= int64(len(ms.entries)) {
		return nil, ctx.Err()
	}
	rest := ms.entries[from:]
	if n > 0 && n < len(rest) {
		rest = rest[:n]
	}
	return append([]Entry(nil), rest...), ctx.Err()
}

func (s *memStore) Stat(ctx context.Context, id string) (Info, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ms, ok := s.sessions[id]
	if !ok {
		return Info{}, ErrNotFound
	}
	return ms.info(), ctx.Err()
}

func (s *memStore) List(ctx context.Context) ([]Info, error) {
	s.mu.Lock()
	out := make([]Info, 0, len(s.sessions))
	for _, ms := range s.sessions {
		out = append(out, ms.info())
	}
	s.mu.Unlock()
	sortInfos(out)
	return out, ctx.Err()
}

func (s *memStore) Delete(ctx context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ms, ok := s.sessions[id]; ok {
		if ms.owned {
			return ErrAlreadyOwned
		}
		delete(s.sessions, id)
	}
	return ctx.Err()
}

func (ms *memSession) info() Info {
	return Info{Header: cloneHeader(ms.header), Entries: int64(len(ms.entries)), Updated: ms.updated}
}

type memHandle struct {
	st     *memStore
	ms     *memSession
	access Access
	closed bool
	log    *log
}

// sync adds the session's entries the handle has not seen (st.mu held).
func (h *memHandle) sync() {
	for _, e := range h.ms.entries[len(h.log.entries):] {
		h.log.add(e)
	}
}

func (h *memHandle) Header() Header { return cloneHeader(h.ms.header) }
func (h *memHandle) Access() Access { return h.access }

func (h *memHandle) Len() int64 {
	h.st.mu.Lock()
	defer h.st.mu.Unlock()
	return int64(len(h.log.entries))
}

func (h *memHandle) Read(ctx context.Context, from int64, n int) ([]Entry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h.st.mu.Lock()
	defer h.st.mu.Unlock()
	if h.closed {
		return nil, ErrClosed
	}
	h.sync()
	return h.log.read(from, n), nil
}

func (h *memHandle) Leaf() string {
	h.st.mu.Lock()
	defer h.st.mu.Unlock()
	return h.log.leaf
}

func (h *memHandle) SetLeaf(id string) error {
	h.st.mu.Lock()
	defer h.st.mu.Unlock()
	if h.closed {
		return ErrClosed
	}
	h.sync()
	return h.log.setLeaf(id)
}

func (h *memHandle) Append(ctx context.Context, es ...Entry) ([]Entry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h.st.mu.Lock()
	defer h.st.mu.Unlock()
	switch {
	case h.closed:
		return nil, ErrClosed
	case h.access != ReadWrite:
		return nil, ErrReadOnly
	}
	out, err := h.log.prepare(es, time.Now().UTC())
	if err != nil {
		return nil, err
	}
	h.log.commit(out)
	h.ms.entries = append(h.ms.entries, out...)
	h.ms.updated = time.Now().UTC()
	return slices.Clone(out), nil
}

func (h *memHandle) Flush(ctx context.Context) error {
	h.st.mu.Lock()
	defer h.st.mu.Unlock()
	if h.closed {
		return ErrClosed
	}
	return ctx.Err()
}

func (h *memHandle) Close() error {
	h.st.mu.Lock()
	defer h.st.mu.Unlock()
	if !h.closed && h.access == ReadWrite {
		h.ms.owned = false
	}
	h.closed = true
	return nil
}

func newHeader(h Header) (Header, error) {
	if h.ID == "" {
		h.ID = newID() + newID()
	} else if !validThreadRe.MatchString(h.ID) || len(h.ID) > 256 {
		return h, ErrInvalid
	}
	h.Version = formatVersion
	h.Created = time.Now().UTC()
	h.Meta = maps.Clone(h.Meta)
	return h, nil
}

func cloneHeader(h Header) Header { h.Meta = maps.Clone(h.Meta); return h }

func sortInfos(out []Info) {
	slices.SortFunc(out, func(a, b Info) int {
		if c := b.Updated.Compare(a.Updated); c != 0 {
			return c
		}
		return strings.Compare(a.Header.ID, b.Header.ID)
	})
}
