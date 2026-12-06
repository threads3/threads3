package serve

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/threads3/threads3/agent"
)

// QuotaRequest describes one admitted run.
type QuotaRequest struct {
	Agent  string
	Thread string
}

// QuotaLease is released when a run finishes. Tokens is the provider-reported
// total input+output usage when known.
type QuotaLease interface {
	Done(tokens int64)
}

// QuotaPolicy admits work for one tenant.
type QuotaPolicy interface {
	Admit(context.Context, string, QuotaRequest) (QuotaLease, error)
}

var ErrQuotaExceeded = errors.New("serve: quota exceeded")

type noopQuotaLease struct{}

func (noopQuotaLease) Done(int64) {}

// MemoryQuota is a process-local fixed-window quota. Distributed
// deployments should provide a shared QuotaPolicy.
type MemoryQuota struct {
	MaxConcurrent   int
	RunsPerMinute   int
	TokensPerMinute int64

	mu   sync.Mutex
	rows map[string]*quotaRow
}

type quotaRow struct {
	active int
	start  time.Time
	runs   int
	tokens int64
}

type memoryQuotaLease struct {
	q      *MemoryQuota
	tenant string
}

func (q *MemoryQuota) Admit(_ context.Context, tenant string, _ QuotaRequest) (QuotaLease, error) {
	if q == nil {
		return noopQuotaLease{}, nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.rows == nil {
		q.rows = map[string]*quotaRow{}
	}
	r := q.rows[tenant]
	if r == nil {
		r = &quotaRow{start: time.Now()}
		q.rows[tenant] = r
	}
	if time.Since(r.start) >= time.Minute {
		r.start = time.Now()
		r.runs = 0
		r.tokens = 0
	}
	if q.MaxConcurrent > 0 && r.active >= q.MaxConcurrent || q.RunsPerMinute > 0 && r.runs >= q.RunsPerMinute || q.TokensPerMinute > 0 && r.tokens >= q.TokensPerMinute {
		return nil, ErrQuotaExceeded
	}
	r.active++
	r.runs++
	return memoryQuotaLease{q: q, tenant: tenant}, nil
}

func (l memoryQuotaLease) Done(tokens int64) {
	l.q.mu.Lock()
	defer l.q.mu.Unlock()
	r := l.q.rows[l.tenant]
	if r == nil {
		return
	}
	if r.active > 0 {
		r.active--
	}
	if time.Since(r.start) >= time.Minute {
		r.start = time.Now()
		r.runs = 0
		r.tokens = 0
	}
	r.tokens += tokens
}

func resultTokens(r *agent.Result) int64 {
	if r == nil || r.Usage == nil {
		return 0
	}
	return r.Usage.InputTokens + r.Usage.CacheReadTokens + r.Usage.CacheWriteTokens + r.Usage.OutputTokens
}

func runTokens(r *Run) int64 {
	if r == nil {
		return 0
	}
	return resultTokens(r.Result)
}
