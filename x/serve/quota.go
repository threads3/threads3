package serve

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

// QuotaRequest describes one admitted run.
type QuotaRequest struct {
	Agent  string
	Thread string
}

// QuotaLease is released when a run finishes. Tokens is the provider-reported
// input+output usage when known.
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

func (s *Server) threadLeaf(ctx context.Context, thread string) string {
	h, err := s.cfg.Store.Open(ctx, thread, log.ReadOnly)
	if err != nil {
		return ""
	}
	defer h.Close()
	return h.Leaf()
}

func (s *Server) invocationTokens(ctx context.Context, thread, before string) int64 {
	ctx = context.WithoutCancel(ctx)
	h, err := s.cfg.Store.Open(ctx, thread, log.ReadOnly)
	if err != nil {
		return 0
	}
	defer h.Close()
	all, err := log.All(ctx, h)
	if err != nil {
		return 0
	}
	path, err := log.Path(all, h.Leaf())
	if err != nil {
		return 0
	}
	start := -1
	if before != "" {
		for i, e := range path {
			if e.ID == before {
				start = i
				break
			}
		}
		if start < 0 {
			return 0
		}
	}
	var total int64
	for _, e := range path[start+1:] {
		if !log.Message.Is(e) {
			continue
		}
		m, err := log.Message.Decode(e)
		if err != nil || m.Role != schema.RoleAssistant || m.Usage == nil || !m.Usage.Known {
			continue
		}
		total += m.Usage.InputTokens + m.Usage.OutputTokens
	}
	return total
}
