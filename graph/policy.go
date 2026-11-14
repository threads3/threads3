package graph

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// Node fault tolerance (design 22 F1, compare LangGraph RetryPolicy /
// timeout / error_handler / set_node_defaults).
//
// These are the workflow's own policies, not kernel.RetryPolicy /
// kernel.CachePolicy: kernelgraph runs them inside one kernel node so the
// engine semantics hold — non-retryable codes (budget, cancel, denied,
// invalid input, approval), a graph.node_retry event and a fresh call id
// per attempt, a per-attempt timeout, an on_error route, and a cache key
// over the node configuration + the state values it reads. Only the
// cache store is shared with the kernel (NodeCache, kernelgraph.CacheOf).

// RetryPolicy retries a failed node attempt with exponential backoff.
type RetryPolicy struct {
	// MaxAttempts counts the first attempt (1–MaxRetryAttempts; 0 = 1).
	MaxAttempts int `json:"max_attempts,omitempty"`
	// BackoffMS is the first delay (default 1000), doubled per retry up
	// to MaxBackoffMS (default 30000).
	BackoffMS    int `json:"backoff_ms,omitempty"`
	MaxBackoffMS int `json:"max_backoff_ms,omitempty"`
}

// ErrorRoute continues the graph after a node failed for good.
type ErrorRoute struct {
	// To is the node to continue with (END ends the run successfully).
	To string `json:"to"`
	// Key, when set, receives {"node","code","message"} of the failure.
	Key string `json:"key,omitempty"`
}

// NodeDefaults apply to every node that does not set its own.
type NodeDefaults struct {
	Retry   *RetryPolicy `json:"retry,omitempty"`
	Timeout string       `json:"timeout,omitempty"`
	OnError *ErrorRoute  `json:"on_error,omitempty"`
}

// Limits of the fault-tolerance settings.
const (
	MaxRetryAttempts = 5
	MinNodeTimeout   = time.Second
	MaxNodeTimeout   = time.Hour
)

// Retryable reports whether a node kind's failures can be retried
// (control nodes fail through their children; interrupts never fail).
func (k Kind) Retryable() bool {
	return k == KindModel || k == KindTool || k == KindCompute || k == KindAgent
}

// Effective is node name's n with g's defaults filled in where n sets
// nothing. Retry and timeout defaults only reach retryable kinds; the
// default error route skips its own target (no self-loop).
func (g Graph) Effective(name string, n Node) Node {
	d := g.Defaults
	if d == nil {
		return n
	}
	if n.Retry == nil && n.Kind.Retryable() {
		n.Retry = d.Retry
	}
	if n.Timeout == "" && n.Kind.Retryable() {
		n.Timeout = d.Timeout
	}
	if n.OnError == nil && n.Kind != KindInterrupt && (d.OnError == nil || d.OnError.To != name) {
		n.OnError = d.OnError
	}
	return n
}

// Attempts is the policy's attempt count (≥1).
func (p *RetryPolicy) Attempts() int {
	if p == nil || p.MaxAttempts < 1 {
		return 1
	}
	return min(p.MaxAttempts, MaxRetryAttempts)
}

// Delay is the wait before attempt (2-based: the first retry is attempt 2).
func (p *RetryPolicy) Delay(attempt int) time.Duration {
	base, maxD := 1000, 30000
	if p != nil && p.BackoffMS > 0 {
		base = p.BackoffMS
	}
	if p != nil && p.MaxBackoffMS > 0 {
		maxD = p.MaxBackoffMS
	}
	d := time.Duration(base) * time.Millisecond
	for i := 2; i < attempt; i++ {
		d *= 2
	}
	return min(d, time.Duration(maxD)*time.Millisecond)
}

// TimeoutDuration parses the node's per-attempt timeout (0 = none).
func (n Node) TimeoutDuration() time.Duration {
	if n.Timeout == "" {
		return 0
	}
	d, _ := time.ParseDuration(n.Timeout)
	return d
}

func (g Graph) validatePolicy(ctx string, retry *RetryPolicy, timeout string, onErr *ErrorRoute) error {
	if retry != nil {
		if retry.MaxAttempts < 0 || retry.MaxAttempts > MaxRetryAttempts {
			return fmt.Errorf("%s: retry max_attempts must be 1-%d", ctx, MaxRetryAttempts)
		}
		if retry.BackoffMS < 0 || retry.MaxBackoffMS < 0 || retry.BackoffMS > 600000 || retry.MaxBackoffMS > 600000 {
			return fmt.Errorf("%s: retry backoff must be 0-600000 ms", ctx)
		}
	}
	if timeout != "" {
		d, err := time.ParseDuration(timeout)
		if err != nil || d < MinNodeTimeout || d > MaxNodeTimeout {
			return fmt.Errorf("%s: timeout must be a duration between %s and %s", ctx, MinNodeTimeout, MaxNodeTimeout)
		}
	}
	if onErr != nil {
		if onErr.To != END {
			if _, ok := g.Nodes[onErr.To]; !ok {
				return fmt.Errorf("%s: on_error targets unknown node %q", ctx, onErr.To)
			}
		}
		if onErr.Key != "" && (strings.Contains(onErr.Key, ".") || !g.declared(onErr.Key)) {
			return fmt.Errorf("%s: on_error key %q not declared in state", ctx, onErr.Key)
		}
	}
	return nil
}

// CachePolicy reuses a node's output for the same inputs (design 22 F3,
// compare LangGraph CachePolicy): model, compute and read-only tool nodes.
type CachePolicy struct {
	// TTL is a Go duration (1s–720h).
	TTL string `json:"ttl"`
}

// Cacheable reports whether a node kind's output may be cached (tool
// nodes additionally need a read-only tool, checked at run time).
func (k Kind) Cacheable() bool { return k == KindModel || k == KindCompute || k == KindTool }

// CacheTTL parses the policy's TTL (0 = no caching).
func (n Node) CacheTTL() time.Duration {
	if n.Cache == nil {
		return 0
	}
	d, _ := time.ParseDuration(n.Cache.TTL)
	return d
}

func validateCache(ctx string, n Node) error {
	if n.Cache == nil {
		return nil
	}
	if !n.Kind.Cacheable() {
		return fmt.Errorf("%s: cache applies to model, compute and tool nodes", ctx)
	}
	d, err := time.ParseDuration(n.Cache.TTL)
	if err != nil || d < time.Second || d > 720*time.Hour {
		return fmt.Errorf("%s: cache ttl must be a duration between 1s and 720h", ctx)
	}
	return nil
}

// NodeCache stores graph node outputs for Node.Cache (design 22 F3): the
// one interface the engine (runtime.NodeCache) and the kernel compiler
// (kernelgraph.Cache) share. Get misses on expired entries; a cache never
// fails a run. kernelgraph.CacheOf adapts any kernel.Cache (the kernel's
// node-result cache, e.g. kernel.NewMemoryCache) to it.
type NodeCache interface {
	Get(ctx context.Context, key string) (json.RawMessage, bool)
	Put(ctx context.Context, key string, val json.RawMessage, ttl time.Duration)
}
