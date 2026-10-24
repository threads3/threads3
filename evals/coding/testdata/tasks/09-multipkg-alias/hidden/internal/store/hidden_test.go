package store

import "testing"

func TestHiddenAllIsACopy(t *testing.T) {
	s := New()
	s.Add(User{ID: 1, Name: "a", Tags: []string{"t1"}})
	all := s.All()
	all[0].Name = "changed"
	all[0].Tags[0] = "changed"
	all = append(all, User{ID: 9})
	got := s.All()
	if len(got) != 1 || got[0].Name != "a" || got[0].Tags[0] != "t1" {
		t.Fatalf("All() aliases internal state: %+v", got)
	}
	g, _ := s.Get(1)
	g.Tags[0] = "changed"
	if got, _ := s.Get(1); got.Tags[0] != "t1" {
		t.Fatalf("Get() aliases Tags: %+v", got)
	}
}
