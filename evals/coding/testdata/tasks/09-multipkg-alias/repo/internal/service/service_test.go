package service

import (
	"testing"

	"evaltask/internal/store"
)

func TestActive(t *testing.T) {
	st := store.New()
	st.Add(store.User{ID: 1, Name: "a", Active: true})
	st.Add(store.User{ID: 2, Name: "b"})
	if got := New(st).Active(); len(got) != 1 || got[0].ID != 1 {
		t.Fatalf("Active = %+v", got)
	}
}
