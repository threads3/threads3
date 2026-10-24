package events

import (
	"testing"
	"time"
)

func ticking() func() time.Time {
	t := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	return func() time.Time { t = t.Add(time.Second); return t }
}

func TestListPagesNewestFirst(t *testing.T) {
	s := NewStore(ticking())
	for i := 0; i < 45; i++ {
		s.Add("click")
	}
	var ids []int64
	cursor := ""
	for {
		p, err := s.List(cursor, 20)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range p.Events {
			ids = append(ids, e.ID)
		}
		if p.NextCursor == "" {
			break
		}
		cursor = p.NextCursor
	}
	if len(ids) != 45 {
		t.Fatalf("got %d events, want 45", len(ids))
	}
	for i, id := range ids {
		if want := int64(45 - i); id != want {
			t.Fatalf("ids[%d] = %d, want %d", i, id, want)
		}
	}
}

func TestListDefaultLimit(t *testing.T) {
	s := NewStore(ticking())
	for i := 0; i < 30; i++ {
		s.Add("view")
	}
	p, err := s.List("", 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Events) != DefaultLimit || p.NextCursor == "" {
		t.Fatalf("got %d events, next %q", len(p.Events), p.NextCursor)
	}
}
