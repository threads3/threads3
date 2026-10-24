package memory

import (
	"context"
	"time"

	"github.com/threads3/framework/internal/id"
	"github.com/threads3/framework/store"
)

// readTransactor is the optional store.Store read path (both shipped
// backends implement it); Transact is the fallback.
type readTransactor interface {
	Read(ctx context.Context, fn func(store.Tx) error) error
}

// ProjectStore persists project memory inside the runtime store, scoped
// to the given scope.
type ProjectStore struct {
	st    store.Store
	scope string
}

// NewProjectStore returns a Store backed by the runtime store's memories
// table. scope defaults to "local".
func NewProjectStore(st store.Store, scope string) *ProjectStore {
	if scope == "" {
		scope = "local"
	}
	return &ProjectStore{st: st, scope: scope}
}

func (p *ProjectStore) tx(ctx context.Context, write bool, fn func(store.Tx) error) error {
	if !write {
		if rt, ok := p.st.(readTransactor); ok {
			return rt.Read(ctx, fn)
		}
	}
	return p.st.Transact(ctx, fn)
}

// Add stores e (ID and CreatedAt assigned when empty).
func (p *ProjectStore) Add(ctx context.Context, e Entry) (Entry, error) {
	if err := Validate(e); err != nil {
		return Entry{}, err
	}
	if e.ID == "" {
		e.ID = id.New("mem")
	}
	if e.CreatedAt.IsZero() {
		e.CreatedAt = time.Now().UTC()
	}
	err := p.tx(ctx, true, func(tx store.Tx) error {
		rec := toRecord(e)
		rec.Scope = p.scope
		return tx.Memories().Insert(ctx, rec)
	})
	return e, err
}

// List returns entries of a kind ("" = all), newest first.
func (p *ProjectStore) List(ctx context.Context, kind string) ([]Entry, error) {
	var out []Entry
	err := p.tx(ctx, false, func(tx store.Tx) error {
		recs, err := tx.Memories().List(ctx, p.scope, kind)
		if err != nil {
			return err
		}
		for _, r := range recs {
			out = append(out, fromRecord(r))
		}
		return nil
	})
	return out, err
}

// Delete removes an entry; unknown ids yield not_found.
func (p *ProjectStore) Delete(ctx context.Context, entryID string) error {
	return p.tx(ctx, true, func(tx store.Tx) error {
		return tx.Memories().Delete(ctx, p.scope, entryID)
	})
}

// Search returns keyword matches across all kinds in this store.
func (p *ProjectStore) Search(ctx context.Context, query string, limit int) ([]Entry, error) {
	all, err := p.List(ctx, "")
	if err != nil {
		return nil, err
	}
	return Search(all, query, limit), nil
}
