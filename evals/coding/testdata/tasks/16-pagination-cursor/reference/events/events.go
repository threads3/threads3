// Package events is an in-memory activity log with paginated listing.
package events

import (
	"encoding/base64"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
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

// key orders events newest first; ID breaks timestamp ties.
type key struct {
	at int64
	id int64
}

func (k key) before(o key) bool { // k sorts after o in the listing
	if k.at != o.at {
		return k.at < o.at
	}
	return k.id < o.id
}

func keyOf(e Event) key { return key{e.CreatedAt.UnixNano(), e.ID} }

const cursorPrefix = "v1:"

func encodeCursor(k key) string {
	return base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf("%s%d:%d", cursorPrefix, k.at, k.id)))
}

func decodeCursor(c string) (key, error) {
	b, err := base64.RawURLEncoding.DecodeString(c)
	if err != nil || !strings.HasPrefix(string(b), cursorPrefix) {
		return key{}, ErrInvalidCursor
	}
	parts := strings.Split(strings.TrimPrefix(string(b), cursorPrefix), ":")
	if len(parts) != 2 {
		return key{}, ErrInvalidCursor
	}
	at, err1 := strconv.ParseInt(parts[0], 10, 64)
	id, err2 := strconv.ParseInt(parts[1], 10, 64)
	if err1 != nil || err2 != nil || id <= 0 {
		return key{}, ErrInvalidCursor
	}
	return key{at, id}, nil
}

// List returns events newest first. cursor is "" for the first page or the
// NextCursor of the previous page; limit <= 0 means DefaultLimit and values
// above MaxLimit are capped.
func (s *Store) List(cursor string, limit int) (Page, error) {
	if limit <= 0 {
		limit = DefaultLimit
	}
	if limit > MaxLimit {
		limit = MaxLimit
	}
	var after *key
	if cursor != "" {
		k, err := decodeCursor(cursor)
		if err != nil {
			return Page{}, err
		}
		after = &k
	}
	s.mu.Lock()
	sorted := append([]Event(nil), s.events...)
	s.mu.Unlock()
	sort.Slice(sorted, func(i, j int) bool { return keyOf(sorted[j]).before(keyOf(sorted[i])) })
	start := 0
	if after != nil {
		start = sort.Search(len(sorted), func(i int) bool { return keyOf(sorted[i]).before(*after) })
	}
	end := start + limit
	if end > len(sorted) {
		end = len(sorted)
	}
	p := Page{Events: sorted[start:end]}
	if end < len(sorted) && end > start {
		p.NextCursor = encodeCursor(keyOf(sorted[end-1]))
	}
	return p, nil
}
