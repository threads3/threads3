// Package events is an in-memory activity log with paginated listing.
package events

import (
	"errors"
	"sort"
	"strconv"
	"sync"
	"time"
)

// Event is one activity record.
type Event struct {
	ID        int64
	Kind      string
	CreatedAt time.Time
}

// ErrInvalidCursor is returned when a cursor cannot be decoded.
var ErrInvalidCursor = errors.New("invalid cursor")

// Page size bounds.
const (
	DefaultLimit = 20
	MaxLimit     = 100
)

// Store keeps events in memory. It is safe for concurrent use.
type Store struct {
	mu     sync.Mutex
	nextID int64
	events []Event
	now    func() time.Time
}

// NewStore returns an empty store; now supplies event timestamps.
func NewStore(now func() time.Time) *Store {
	if now == nil {
		now = time.Now
	}
	return &Store{now: now}
}

// Add records an event.
func (s *Store) Add(kind string) Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextID++
	e := Event{ID: s.nextID, Kind: kind, CreatedAt: s.now()}
	s.events = append(s.events, e)
	return e
}

// Page is one page of results, newest first.
type Page struct {
	Events []Event
	// NextCursor fetches the following page; "" when there are no more events.
	NextCursor string
}

// List returns events newest first. cursor is "" for the first page or the
// NextCursor of the previous page; limit <= 0 means DefaultLimit and values
// above MaxLimit are capped.
func (s *Store) List(cursor string, limit int) (Page, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit <= 0 {
		limit = DefaultLimit
	}
	if limit > MaxLimit {
		limit = MaxLimit
	}
	sorted := append([]Event(nil), s.events...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].CreatedAt.After(sorted[j].CreatedAt) })
	offset := 0
	if cursor != "" {
		n, err := strconv.Atoi(cursor)
		if err != nil || n < 0 {
			return Page{}, ErrInvalidCursor
		}
		offset = n
	}
	if offset > len(sorted) {
		offset = len(sorted)
	}
	end := offset + limit
	if end > len(sorted) {
		end = len(sorted)
	}
	p := Page{Events: sorted[offset:end]}
	if end < len(sorted) {
		p.NextCursor = strconv.Itoa(end)
	}
	return p, nil
}
