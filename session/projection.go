package session

// Projection derives a view from entries: Fold must be a pure function of
// its arguments — it may not modify v (return a new value instead), the
// entry, or anything outside — so a view can be rebuilt from the log at
// any time, kept incrementally, or cached per entry. sessiontest.Projection
// checks a projection against a log.
type Projection[V any] interface {
	Init() V
	Fold(v V, e Entry) (V, error)
}

// Fold is a Projection built from functions (Zero nil = V's zero value).
type Fold[V any] struct {
	Zero func() V
	Step func(v V, e Entry) (V, error)
}

// Init returns the empty view.
func (f Fold[V]) Init() V {
	if f.Zero == nil {
		var v V
		return v
	}
	return f.Zero()
}

// Fold applies one entry.
func (f Fold[V]) Fold(v V, e Entry) (V, error) { return f.Step(v, e) }

// Project folds es through p from its empty view.
func Project[V any](p Projection[V], es []Entry) (V, error) {
	return ProjectFrom(p, p.Init(), es)
}

// ProjectFrom folds es through p starting at v (a view of earlier
// entries).
func ProjectFrom[V any](p Projection[V], v V, es []Entry) (V, error) {
	for _, e := range es {
		var err error
		if v, err = p.Fold(v, e); err != nil {
			return v, err
		}
	}
	return v, nil
}
