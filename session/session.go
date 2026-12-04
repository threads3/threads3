// Package session is the compatibility facade of package log. It keeps
// the pre-rename API compiling while threads3 moves its thread storage to
// log; new code should import github.com/threads3/threads3/log directly.
package session

import (
	"context"
	"database/sql"
	"time"

	"github.com/threads3/threads3/log"
)

type (
	Entry             = log.Entry
	Type[T any]       = log.Type[T]
	Access            = log.Access
	Header            = log.Header
	Info              = log.Info
	Store             = log.Store
	Handle            = log.Handle
	InjectedMessage   = log.InjectedMessage
	Section           = log.Section
	SectionPatch      = log.SectionPatch
	SystemPatch       = log.SystemPatch
	SystemState       = log.SystemState
	ModelChange       = log.ModelChange
	CompactionData    = log.CompactionData
	ContextEditData   = log.ContextEditData
	BranchSummaryData = log.BranchSummaryData
	LabelData         = log.LabelData
	TurnStartData     = log.TurnStartData
	TurnEndData       = log.TurnEndData
	ToolDispatchData  = log.ToolDispatchData
	UsageData         = log.UsageData
	View              = log.View
	PendingCall       = log.PendingCall
	Interruption      = log.Interruption
	Projection[V any] = log.Projection[V]
	Fold[V any]       = log.Fold[V]
	Tracked[V any]    = log.Tracked[V]
	SQLDialect        = log.SQLDialect
	SQLStore          = log.SQLStore
	SQLOption         = log.SQLOption
)

const (
	ReadOnly  = log.ReadOnly
	ReadWrite = log.ReadWrite

	Version = log.Version

	EndDone        = log.EndDone
	EndPaused      = log.EndPaused
	EndCancelled   = log.EndCancelled
	EndFailed      = log.EndFailed
	EndInterrupted = log.EndInterrupted

	EffectRead          = log.EffectRead
	EffectWrite         = log.EffectWrite
	EffectExec          = log.EffectExec
	EffectExternalWrite = log.EffectExternalWrite

	SourceSummary       = log.SourceSummary
	SourceBranchSummary = log.SourceBranchSummary

	SQLite   = log.SQLite
	Postgres = log.Postgres
	MySQL    = log.MySQL

	SQLLeaseTTL = log.SQLLeaseTTL
)

var (
	ErrNotFound      = log.ErrNotFound
	ErrExists        = log.ErrExists
	ErrAlreadyOwned  = log.ErrAlreadyOwned
	ErrReadOnly      = log.ErrReadOnly
	ErrClosed        = log.ErrClosed
	ErrUnknownType   = log.ErrUnknownType
	ErrInvalid       = log.ErrInvalid
	ErrFutureVersion = log.ErrFutureVersion
	ErrCorrupt       = log.ErrCorrupt
	ErrOwnershipLost = log.ErrOwnershipLost

	Message       = log.Message
	Injected      = log.Injected
	System        = log.System
	Model         = log.Model
	Compaction    = log.Compaction
	ContextEdit   = log.ContextEdit
	BranchSummary = log.BranchSummary
	Label         = log.Label
	TurnStart     = log.TurnStart
	TurnEnd       = log.TurnEnd
	ToolDispatch  = log.ToolDispatch
	Usage         = log.Usage
)

func Register[T any](name string, validate func(T) error) Type[T] {
	return log.Register(name, validate)
}

func NewMemory() Store { return log.NewMemory() }

func NewJSONL(dir string) Store { return log.NewJSONL(dir) }

func NewSQL(db *sql.DB, d SQLDialect, scope string, opts ...SQLOption) (Store, error) {
	return log.NewSQL(db, d, scope, opts...)
}

func SQLDDL(d SQLDialect) []string { return log.SQLDDL(d) }

func WithSQLLeaseTTL(d time.Duration) SQLOption { return log.WithSQLLeaseTTL(d) }

func WithSQLKey(key []byte) SQLOption { return log.WithSQLKey(key) }

func All(ctx context.Context, h Handle) ([]Entry, error) { return log.All(ctx, h) }

func Fork(ctx context.Context, dst Store, src Handle, at string, h Header) (Handle, error) {
	return log.Fork(ctx, dst, src, at, h)
}

func Path(es []Entry, leaf string) ([]Entry, error) { return log.Path(es, leaf) }

func BuildView(path []Entry) (View, error) { return log.BuildView(path) }

func Load(ctx context.Context, h Handle) (View, error) { return log.Load(ctx, h) }

func Interrupted(path []Entry) (Interruption, error) { return log.Interrupted(path) }

func Closers(in Interruption, now time.Time) []Entry { return log.Closers(in, now) }

func Project[V any](p Projection[V], es []Entry) (V, error) { return log.Project(p, es) }

func ProjectFrom[V any](p Projection[V], v V, es []Entry) (V, error) {
	return log.ProjectFrom(p, v, es)
}

func Advance[V any](p Projection[V], t Tracked[V], path []Entry) (Tracked[V], error) {
	return log.Advance(p, t, path)
}

func AdvanceSession[V any](ctx context.Context, h Handle, p Projection[V], t Tracked[V]) (Tracked[V], error) {
	return log.AdvanceSession(ctx, h, p, t)
}
