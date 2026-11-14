package remote_test

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/govern"
	"github.com/threads3/framework/govern/remote"
)

func TestProbeReportsRequestDecisionAndPermissions(t *testing.T) {
	s := &svc{byHook: func(r *remote.Request) string { return `{"route_model":"small","append_system":"x"}` }}
	m := &remote.Middleware{Spec: remote.Spec{ID: "ext", Hooks: []string{remote.HookBeforeModel}, Scope: remote.DataScope{Messages: "last_turn"}}, Call: s.call}
	p := m.Probe(context.Background(), remote.HookBeforeModel, nil, govern.PermsTenant)
	if p.Error != "" || !strings.Contains(string(p.Request), `"simulation":true`) || !strings.Contains(string(p.Request), "A1024") ||
		len(p.Required) != 1 || p.Required[0] != agentkit.PermRouteModel || len(p.Missing) != 1 {
		t.Fatalf("probe %+v", p)
	}
	bad := &svc{byHook: func(r *remote.Request) string { return `{"verdict":"maybe"}` }}
	m.Call = bad.call
	if p := m.Probe(context.Background(), remote.HookAfterModel, nil, nil); p.Error != "" {
		// verdict values are checked when applied, the shape here is valid
		t.Fatalf("probe shape: %+v", p)
	}
	if p := m.Probe(context.Background(), "wrap_model_call", nil, nil); p.Error == "" {
		t.Fatal("unsupported hook must be reported")
	}
}

func TestConformanceFindsNondeterminismAndNonConvergingFolds(t *testing.T) {
	var n atomic.Int32
	flaky := &svc{byHook: func(r *remote.Request) string {
		if n.Add(1)%2 == 0 {
			return `{"append_system":"b"}`
		}
		return `{"append_system":"a"}`
	}}
	m := &remote.Middleware{Spec: remote.Spec{ID: "ext", Hooks: []string{remote.HookBeforeModel}}, Call: flaky.call}
	items := m.Conformance(context.Background(), govern.PermsTenant)
	if failed(items, "same delivery, same result") == nil {
		t.Fatalf("nondeterminism not found: %+v", items)
	}
	folder := &svc{byHook: func(r *remote.Request) string { return `{"fold_history":{"through":1,"summary":"s"}}` }}
	m = &remote.Middleware{Spec: remote.Spec{ID: "ext", Hooks: []string{remote.HookBeforeModel}, Scope: remote.DataScope{Messages: "all"}}, Call: folder.call}
	items = m.Conformance(context.Background(), govern.PermsTenant)
	if failed(items, "no repeated proposal after folding") == nil {
		t.Fatalf("non-converging fold not found: %+v", items)
	}
	good := &svc{byHook: func(r *remote.Request) string { return `{"verdict":"allow"}` }}
	m = &remote.Middleware{Spec: remote.Spec{ID: "ext", Hooks: []string{remote.HookBeforeToolCall}}, Call: good.call}
	for _, it := range m.Conformance(context.Background(), govern.PermsTenant) {
		if !it.OK {
			t.Fatalf("a conforming service failed %+v", it)
		}
	}
	// over-reaching decisions are reported against the grant
	router := &svc{byHook: func(r *remote.Request) string { return `{"route_model":"x"}` }}
	m = &remote.Middleware{Spec: remote.Spec{ID: "ext", Hooks: []string{remote.HookBeforeModel}}, Call: router.call}
	if failed(m.Conformance(context.Background(), govern.PermsTenant), "permissions within the approved set") == nil {
		t.Fatal("permission overreach not found")
	}
}

func failed(items []remote.CheckItem, check string) *remote.CheckItem {
	for i := range items {
		if items[i].Check == check && !items[i].OK {
			return &items[i]
		}
	}
	return nil
}
