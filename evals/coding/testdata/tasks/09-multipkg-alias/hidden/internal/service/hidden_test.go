package service

import (
	"sort"
	"testing"

	"evaltask/internal/store"
)

func TestHiddenCallerMayMutate(t *testing.T) {
	st := store.New()
	st.Add(store.User{ID: 1, Name: "carol", Tags: []string{"x"}, Active: true})
	st.Add(store.User{ID: 2, Name: "alice"})
	svc := New(st)
	u := svc.Users()
	sort.Slice(u, func(i, j int) bool { return u[i].Name < u[j].Name })
	u[0].Name = "mallory"
	if got := svc.Users(); got[0].ID != 1 || got[0].Name != "carol" || got[1].Name != "alice" {
		t.Fatalf("service leaked internal state: %+v", got)
	}
	a := svc.Active()
	a[0].Name = "eve"
	if got, _ := st.Get(1); got.Name != "carol" {
		t.Fatalf("Active leaked: %+v", got)
	}
}
