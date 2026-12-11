package log

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Errors reported by stores and handles (test with errors.Is).
var (
	ErrNotFound      = errors.New("log: not found")
	ErrExists        = errors.New("log: already exists")
	ErrAlreadyOwned  = errors.New("log: already open for writing")
	ErrReadOnly      = errors.New("log: handle is read-only")
	ErrClosed        = errors.New("log: handle is closed")
	ErrUnknownType   = errors.New("log: unknown entry type")
	ErrInvalid       = errors.New("log: invalid entry")
	ErrFutureVersion = errors.New("log: stored by a newer format version")
	ErrCorrupt       = errors.New("log: corrupt log")
)

// Version is the current session format version (stored in every
// header). Older logs are migrated when they are opened, one adjacent
// step at a time; logs of a newer version are refused (ErrFutureVersion).
const Version = 2

// Access is what a handle may do.
type Access int

const (
	// ReadOnly handles read; there may be any number of them.
	ReadOnly Access = iota
	// ReadWrite handles also append; a session has at most one at a time.
	ReadWrite
)

// Header is a session's immutable metadata.
type Header struct {
	ID      string    `json:"id"`
	Version int       `json:"version"`
	Created time.Time `json:"created"`
	// Parent and ForkedAt: the session and entry this one was forked from.
	Parent   string            `json:"parent,omitempty"`
	ForkedAt string            `json:"forked_at,omitempty"`
	Meta     map[string]string `json:"meta,omitempty"`
}

// Info describes a stored log.
type Info struct {
	Header  Header
	Entries int64
	Updated time.Time
}

// Store persists sessions. Implementations must be safe for concurrent
// use and pass logtest.Run.
type Store interface {
	// Create stores a new empty session and returns its write handle. An
	// empty h.ID is generated; Version and Created are set by the store.
	// An existing id is ErrExists.
	Create(ctx context.Context, h Header) (Handle, error)
	// Open opens a stored session (ErrNotFound). ReadWrite fails with
	// ErrAlreadyOwned while another write handle is open.
	Open(ctx context.Context, id string, access Access) (Handle, error)
	// Stat describes a stored session (ErrNotFound).
	Stat(ctx context.Context, id string) (Info, error)
	// List describes every stored session, most recently updated first.
	List(ctx context.Context) ([]Info, error)
	// Delete removes a session (absent is not an error); a session with an
	// open write handle is ErrAlreadyOwned.
	Delete(ctx context.Context, id string) error
}

// RangeReader is an optional capability a Store may implement when it can
// read a contiguous entry range without first materializing the whole log in
// a Handle. It has the same visibility contract as Handle.Read: a call
// observes every append that completed before it started, on any handle of
// the same store. Implementations must preserve the immutable entries exactly
// and return ErrNotFound for an absent thread. A negative from is treated as
// zero; n <= 0 means every remaining entry.
//
// Long-lived followers such as audit/event streams use this capability when
// available so one subscriber does not retain a full copy of the thread.
// Stores without an efficient representation may omit it; callers must then
// use an ordinary read-only handle.
type RangeReader interface {
	ReadEntries(ctx context.Context, id string, from int64, n int) ([]Entry, error)
}

// Handle is one open channel onto a stored log. Handles are safe for
// concurrent use; appends through one handle are serialized.
type Handle interface {
	Header() Header
	Access() Access
	// Len is the number of entries the handle has seen.
	Len() int64
	// Read returns up to n entries (n <= 0: all) from offset from. A read
	// observes every append that completed before it started, on any
	// handle of the same store.
	Read(ctx context.Context, from int64, n int) ([]Entry, error)
	// Leaf is the entry the next Append continues from: the last entry
	// appended or read, unless moved with SetLeaf.
	Leaf() string
	// SetLeaf moves the leaf to an existing entry (branching: the next
	// entry becomes its child); "" makes the next entry a new root.
	SetLeaf(id string) error
	// Append validates es and appends them in order, each continuing
	// from the previous (the first from Leaf), and returns them as stored.
	// An entry may carry its own ID (unique, [A-Za-z0-9_-]{1,64}) and
	// Time; Parent must be empty or the leaf it continues from. Appended
	// entries are visible to reads at once but durable only after Flush.
	Append(ctx context.Context, es ...Entry) ([]Entry, error)
	// Flush is the durability barrier: on return every appended entry
	// survives a crash.
	Flush(ctx context.Context) error
	// Close flushes and releases the handle (and write ownership).
	// Idempotent; every other method of a closed handle is ErrClosed.
	Close() error
}

// All returns every entry of h.
func All(ctx context.Context, h Handle) ([]Entry, error) { return h.Read(ctx, 0, 0) }

// Fork creates a session in dst holding the branch of src that ends at
// entry at ("" = src's leaf): the path's entries keep their ids, types,
// data and times; the new header names src and at. It returns the new
// session's write handle — the caller must Close it: on lease-backed
// stores the handle holds write ownership (renewed in the background)
// until then, so a leaked handle starves every later opener. Close also
// flushes, making the copied branch durable.
func Fork(ctx context.Context, dst Store, src Handle, at string, h Header) (Handle, error) {
	es, err := All(ctx, src)
	if err != nil {
		return nil, err
	}
	if at == "" {
		at = src.Leaf()
	}
	path, err := Path(es, at)
	if err != nil {
		return nil, err
	}
	h.Parent, h.ForkedAt = src.Header().ID, at
	cp := make([]Entry, len(path))
	for i, e := range path {
		cp[i] = Entry{ID: e.ID, Time: e.Time, Type: e.Type, Data: e.Data}
	}
	if len(cp) > 0 {
		if _, err := newLog().prepare(cp, time.Now()); err != nil {
			return nil, fmt.Errorf("log: fork: %w", err)
		}
	}
	out, err := dst.Create(ctx, h)
	if err != nil {
		return nil, err
	}
	if len(cp) > 0 {
		if _, err := out.Append(ctx, cp...); err != nil {
			out.Close()
			return nil, fmt.Errorf("log: fork: %w", err)
		}
	}
	return out, nil
}
