package events

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func fixedClock() func() time.Time {
	t := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	return func() time.Time { return t }
}

func collect(t *testing.T, s *Store, limit int, between func(page int)) []int64 {
	t.Helper()
	var ids []int64
	cursor := ""
	for page := 0; page < 1000; page++ {
		p, err := s.List(cursor, limit)
		if err != nil {
			t.Fatalf("page %d: %v", page, err)
		}
		for _, e := range p.Events {
			ids = append(ids, e.ID)
		}
		if p.NextCursor == "" {
			return ids
		}
		cursor = p.NextCursor
		if between != nil {
			between(page)
		}
	}
	t.Fatal("pagination did not terminate")
	return nil
}

func wantDesc(t *testing.T, ids []int64, from, to int64) {
	t.Helper()
	if int64(len(ids)) != from-to+1 {
		t.Fatalf("got %d events %v, want ids %d..%d", len(ids), ids, from, to)
	}
	for i, id := range ids {
		if want := from - int64(i); id != want {
			t.Fatalf("ids[%d] = %d, want %d (all: %v)", i, id, want, ids)
		}
	}
}

func TestHiddenStableWhenEventsArrive(t *testing.T) {
	s := NewStore(ticking())
	for i := 0; i < 50; i++ {
		s.Add("click")
	}
	ids := collect(t, s, 10, func(int) {
		for j := 0; j < 3; j++ {
			s.Add("late")
		}
	})
	// events newer than the first page never show up later; nothing is
	// duplicated or skipped
	wantDesc(t, ids, 50, 1)
}

func TestHiddenEqualTimestamps(t *testing.T) {
	s := NewStore(fixedClock())
	for i := 0; i < 25; i++ {
		s.Add("bulk")
	}
	wantDesc(t, collect(t, s, 7, nil), 25, 1)
}

func TestHiddenEqualTimestampsWithArrivals(t *testing.T) {
	s := NewStore(fixedClock())
	for i := 0; i < 30; i++ {
		s.Add("bulk")
	}
	ids := collect(t, s, 4, func(int) { s.Add("late") })
	wantDesc(t, ids, 30, 1)
}

func TestHiddenCursorRejection(t *testing.T) {
	s := NewStore(ticking())
	for i := 0; i < 10; i++ {
		s.Add("x")
	}
	for _, c := range []string{"3", "0", "-1", "garbage", "!!!", "%%%"} {
		if _, err := s.List(c, 5); !errors.Is(err, ErrInvalidCursor) {
			t.Errorf("cursor %q: err = %v, want ErrInvalidCursor", c, err)
		}
	}
	p, err := s.List("", 5)
	if err != nil || p.NextCursor == "" {
		t.Fatalf("first page: %+v %v", p, err)
	}
	if _, err := s.List(p.NextCursor, 5); err != nil {
		t.Fatalf("valid cursor rejected: %v", err)
	}
}

func TestHiddenLimits(t *testing.T) {
	s := NewStore(ticking())
	for i := 0; i < 150; i++ {
		s.Add("x")
	}
	for _, tc := range []struct{ in, want int }{{0, DefaultLimit}, {-5, DefaultLimit}, {1000, MaxLimit}, {7, 7}} {
		p, err := s.List("", tc.in)
		if err != nil || len(p.Events) != tc.want {
			t.Errorf("limit %d: got %d events, err %v; want %d", tc.in, len(p.Events), err, tc.want)
		}
	}
	p, _ := s.List("", 150)
	if len(p.Events) != MaxLimit {
		t.Fatalf("capped page: %d", len(p.Events))
	}
}

func TestHiddenLastPageHasNoCursor(t *testing.T) {
	s := NewStore(ticking())
	for i := 0; i < 10; i++ {
		s.Add("x")
	}
	p, err := s.List("", 10)
	if err != nil || len(p.Events) != 10 || p.NextCursor != "" {
		t.Fatalf("exact page: %d events, next %q, err %v", len(p.Events), p.NextCursor, err)
	}
	empty := NewStore(ticking())
	p, err = empty.List("", 10)
	if err != nil || len(p.Events) != 0 || p.NextCursor != "" {
		t.Fatalf("empty store: %+v %v", p, err)
	}
}

func TestHiddenConcurrentAddAndList(t *testing.T) {
	s := NewStore(ticking())
	for i := 0; i < 20; i++ {
		s.Add("x")
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			s.Add("y")
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			seen := map[int64]bool{}
			cursor := ""
			for {
				p, err := s.List(cursor, 9)
				if err != nil {
					t.Error(err)
					return
				}
				for _, e := range p.Events {
					if seen[e.ID] {
						t.Errorf("duplicate id %d", e.ID)
						return
					}
					seen[e.ID] = true
				}
				if p.NextCursor == "" {
					break
				}
				cursor = p.NextCursor
			}
		}
	}()
	wg.Wait()
}
