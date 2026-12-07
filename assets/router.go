package assets

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"strings"
)

// Principal is the actor dimension used by rollout rules. Empty Tenant or
// User means the dimension is not distinguished by the caller.
type Principal struct {
	Tenant string `json:"tenant,omitempty"`
	User   string `json:"user,omitempty"`
}

// RouteRule sends a deterministic percentage of matching principals to a
// label. Empty Tenant or User is a wildcard. Percentages are evaluated in
// sorted rule order and share one stable 0-99 bucket per asset/principal.
type RouteRule struct {
	Kind    string `json:"kind"`
	Name    string `json:"name"`
	Tenant  string `json:"tenant,omitempty"`
	User    string `json:"user,omitempty"`
	Label   string `json:"label"`
	Percent int    `json:"percent"`
}

// Router resolves rollout labels against a LabelStore.
type Router struct {
	store Store
	rules []RouteRule
}

// NewRouter validates rules and creates a router. Traffic not covered by
// a matching rule falls back to label "prod" when present, then latest.
func NewRouter(store Store, rules []RouteRule) (*Router, error) {
	if store == nil {
		return nil, fmt.Errorf("%w nil store", ErrInvalid)
	}
	cp := append([]RouteRule(nil), rules...)
	for _, r := range cp {
		if err := ValidateKind(r.Kind); err != nil {
			return nil, err
		}
		if err := ValidateName(r.Name); err != nil {
			return nil, err
		}
		if err := ValidateLabel(r.Label); err != nil {
			return nil, err
		}
		if err := validateToken("tenant", r.Tenant, true); err != nil {
			return nil, err
		}
		if err := validateToken("user", r.User, true); err != nil {
			return nil, err
		}
		if r.Percent < 0 || r.Percent > 100 {
			return nil, fmt.Errorf("%w route percent %d", ErrInvalid, r.Percent)
		}
	}
	sort.SliceStable(cp, func(i, j int) bool {
		if cp[i].Kind != cp[j].Kind {
			return cp[i].Kind < cp[j].Kind
		}
		if cp[i].Name != cp[j].Name {
			return cp[i].Name < cp[j].Name
		}
		if cp[i].Tenant != cp[j].Tenant {
			return cp[i].Tenant < cp[j].Tenant
		}
		if cp[i].User != cp[j].User {
			return cp[i].User < cp[j].User
		}
		return cp[i].Label < cp[j].Label
	})
	groups := map[string][]RouteRule{}
	for _, r := range cp {
		groups[r.Kind+"\x00"+r.Name] = append(groups[r.Kind+"\x00"+r.Name], r)
	}
	for key, rules := range groups {
		if maxRoutePercent(rules) > 100 {
			parts := strings.SplitN(key, "\x00", 2)
			return nil, fmt.Errorf("%w route percentages over 100 for %s/%s", ErrInvalid, parts[0], parts[1])
		}
	}
	return &Router{store: store, rules: cp}, nil
}

// Resolve selects a label for principal and returns its exact digest-pinned
// ref. The selection is deterministic for one asset and principal.
func (r *Router) Resolve(ctx context.Context, kind, name string, p Principal) (Ref, error) {
	if err := ValidateKind(kind); err != nil {
		return Ref{}, err
	}
	if err := ValidateName(name); err != nil {
		return Ref{}, err
	}
	if err := validateToken("tenant", p.Tenant, true); err != nil {
		return Ref{}, err
	}
	if err := validateToken("user", p.User, true); err != nil {
		return Ref{}, err
	}
	bucket := rolloutBucket(kind, name, p)
	base := 0
	for _, rule := range r.rules {
		if rule.Kind != kind || rule.Name != name {
			continue
		}
		if rule.Tenant != "" && rule.Tenant != p.Tenant {
			continue
		}
		if rule.User != "" && rule.User != p.User {
			continue
		}
		if bucket >= base && bucket < base+rule.Percent {
			return r.resolveLabel(ctx, kind, name, rule.Label)
		}
		base += rule.Percent
	}
	ls, ok := r.store.(LabelStore)
	if ok {
		ref, err := ls.ResolveLabel(ctx, kind, name, "prod")
		if err == nil {
			return ref, nil
		}
		if !errors.Is(err, ErrNotFound) {
			return Ref{}, err
		}
	}
	a, err := r.store.Get(ctx, Ref{Kind: kind, Name: name, Version: "latest"})
	if err != nil {
		return Ref{}, err
	}
	ref := a.Ref()
	if err := ValidateRef(ref); err != nil {
		return Ref{}, err
	}
	if !exactVersion(ref) || ref.Digest == "" {
		return Ref{}, fmt.Errorf("%w latest %s/%s resolved inexact ref", ErrInvalid, kind, name)
	}
	return ref, nil
}

func (r *Router) resolveLabel(ctx context.Context, kind, name, label string) (Ref, error) {
	ls, ok := r.store.(LabelStore)
	if !ok {
		return Ref{}, ErrNoLabeler
	}
	ref, err := ls.ResolveLabel(ctx, kind, name, label)
	if err != nil {
		return Ref{}, err
	}
	if err := ValidateRef(ref); err != nil {
		return Ref{}, err
	}
	if !exactVersion(ref) || ref.Digest == "" || ref.Kind != kind || ref.Name != name {
		return Ref{}, fmt.Errorf("%w label %s on %s/%s resolved inexact ref", ErrInvalid, label, kind, name)
	}
	return ref, nil
}

// maxRoutePercent returns the largest percentage any tenant/user pair can
// match, treating empty rule dimensions as wildcards.
func maxRoutePercent(rules []RouteRule) int {
	tenants := map[string]bool{"\x00other": true}
	users := map[string]bool{"\x00other": true}
	for _, r := range rules {
		if r.Tenant != "" {
			tenants[r.Tenant] = true
		}
		if r.User != "" {
			users[r.User] = true
		}
	}
	max := 0
	for tenant := range tenants {
		for user := range users {
			total := 0
			for _, r := range rules {
				if (r.Tenant == "" || r.Tenant == tenant) && (r.User == "" || r.User == user) {
					total += r.Percent
				}
			}
			if total > max {
				max = total
			}
		}
	}
	return max
}

func rolloutBucket(kind, name string, p Principal) int {
	h := sha256.Sum256([]byte(kind + "\x00" + name + "\x00" + p.Tenant + "\x00" + p.User))
	return int(binary.BigEndian.Uint64(h[:8]) % 100)
}
