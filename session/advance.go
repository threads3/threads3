package session

import "context"

// Tracked is a projection's state at a cursor position on a session's
// active branch: View covers every entry of the branch up to and
// including Cursor. Hosts persist it next to their projection rows.
type Tracked[V any] struct {
	View   V
	Cursor string // id of the newest folded entry ("" = nothing yet)
}

// Advance catches t up to the branch path ends at: entries after the
// cursor fold into the view. When the cursor is not on the branch
// anymore — a retry or dropped pending work rewrote the leaf — the view
// is rebuilt from scratch, which projections support because they are
// pure functions of the branch. path must be the active branch in order
// (Path(es, leaf)).
func Advance[V any](p Projection[V], t Tracked[V], path []Entry) (Tracked[V], error) {
	start := 0
	if t.Cursor != "" {
		start = -1
		for i, e := range path {
			if e.ID == t.Cursor {
				start = i + 1
				break
			}
		}
		if start < 0 {
			// divergence: rebuild over the whole branch
			v, err := Project(p, path)
			if err != nil {
				return t, err
			}
			return Tracked[V]{View: v, Cursor: lastID(path)}, nil
		}
	}
	v, err := ProjectFrom(p, t.View, path[start:])
	if err != nil {
		return t, err
	}
	return Tracked[V]{View: v, Cursor: lastID(path)}, nil
}

func lastID(path []Entry) string {
	if len(path) == 0 {
		return ""
	}
	return path[len(path)-1].ID
}

// AdvanceSession reads the handle's active branch and advances t over it.
func AdvanceSession[V any](ctx context.Context, h Handle, p Projection[V], t Tracked[V]) (Tracked[V], error) {
	es, err := All(ctx, h)
	if err != nil {
		return t, err
	}
	path, err := Path(es, h.Leaf())
	if err != nil {
		return t, err
	}
	return Advance(p, t, path)
}
