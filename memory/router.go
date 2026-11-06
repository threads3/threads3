package memory

import (
	"context"
	"sort"

	"github.com/threads3/framework/schema"
)

// Router dispatches entries to a per-kind backing store (project memory
// into the runtime store, user memory into the per-user file). It is the
// Store implementations the runtime and CLI share.
type Router struct {
	// Project backs KindProject entries.
	Project Store
	// User backs KindUser entries.
	User Store
	// Org backs KindOrg entries (read-only to agents; nil = none).
	Org Store
}

var _ Store = (*Router)(nil)

func (r *Router) forKind(kind string) (Store, error) {
	switch kind {
	case KindProject:
		return r.Project, nil
	case KindUser:
		return r.User, nil
	case KindOrg:
		if r.Org != nil {
			return r.Org, nil
		}
	}
	if IsAgentKind(kind) || IsPrincipalKind(kind) {
		return r.Project, nil // agent and principal namespaces live with the project's memories
	}
	return nil, schema.Errorf(schema.CodeInvalidInput,
		"memory kind %q must be project, user or org", kind)
}

// Add stores e in the store for e.Kind.
func (r *Router) Add(ctx context.Context, e Entry) (Entry, error) {
	if err := Validate(e); err != nil {
		return Entry{}, err
	}
	st, err := r.forKind(e.Kind)
	if err != nil {
		return Entry{}, err
	}
	return st.Add(ctx, e)
}

// List merges entries across both stores (kind "" = all), newest first.
func (r *Router) List(ctx context.Context, kind string) ([]Entry, error) {
	if kind != "" {
		st, err := r.forKind(kind)
		if err != nil {
			return nil, err
		}
		return st.List(ctx, kind)
	}
	var out []Entry
	for _, st := range []Store{r.Project, r.User, r.Org} {
		if st == nil {
			continue
		}
		entries, err := st.List(ctx, "")
		if err != nil {
			return nil, err
		}
		out = append(out, entries...)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	return out, nil
}

// Delete removes an entry by id, trying both stores.
func (r *Router) Delete(ctx context.Context, id string) error {
	for _, st := range []Store{r.Project, r.User, r.Org} {
		if st == nil {
			continue
		}
		err := st.Delete(ctx, id)
		if err == nil {
			return nil
		}
		if schema.CodeOf(err) != schema.CodeNotFound {
			return err
		}
	}
	return schema.Errorf(schema.CodeNotFound, "memory %s", id)
}

// Search ranks keyword matches across both stores.
func (r *Router) Search(ctx context.Context, query string, limit int) ([]Entry, error) {
	all, err := r.List(ctx, "")
	if err != nil {
		return nil, err
	}
	return Search(all, query, limit), nil
}
