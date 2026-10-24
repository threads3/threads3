package sse

import (
	"io"
	"strings"
	"testing"
)

func drain(t *testing.T, r *Reader) []Event {
	t.Helper()
	var out []Event
	for {
		ev, err := r.Next()
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		out = append(out, ev)
	}
}

func TestBasic(t *testing.T) {
	r := NewReader(strings.NewReader(
		"event: greeting\ndata: hello\n\nevent: bye\ndata: bye\n\n"))
	got := drain(t, r)
	if len(got) != 2 {
		t.Fatalf("got %d events", len(got))
	}
	if got[0].Event != "greeting" || got[0].Data != "hello" {
		t.Fatalf("event0 = %+v", got[0])
	}
	if got[1].Event != "bye" || got[1].Data != "bye" {
		t.Fatalf("event1 = %+v", got[1])
	}
}

func TestMultiLineData(t *testing.T) {
	r := NewReader(strings.NewReader("data: a\ndata: b\ndata: c\n\n"))
	got := drain(t, r)
	if len(got) != 1 || got[0].Data != "a\nb\nc" {
		t.Fatalf("got %+v", got)
	}
}

func TestCommentsAndBlankLines(t *testing.T) {
	r := NewReader(strings.NewReader(
		": comment one\n\n: comment two\ndata: x\n\n\n"))
	got := drain(t, r)
	if len(got) != 1 || got[0].Data != "x" {
		t.Fatalf("got %+v", got)
	}
}

func TestCRLF(t *testing.T) {
	r := NewReader(strings.NewReader("event: a\r\ndata: 1\r\n\r\n"))
	got := drain(t, r)
	if len(got) != 1 || got[0].Event != "a" || got[0].Data != "1" {
		t.Fatalf("got %+v", got)
	}
}

func TestDataOnlyNoEventField(t *testing.T) {
	// OpenAI-style streams: data-only lines.
	r := NewReader(strings.NewReader("data: {}\ndata: [DONE]\n\n"))
	got := drain(t, r)
	if len(got) != 1 || got[0].Data != "{}\n[DONE]" {
		t.Fatalf("got %+v", got)
	}
}

func TestTrailingPartialLineFlushes(t *testing.T) {
	// Stream ending without a final blank line still yields the event.
	r := NewReader(strings.NewReader("data: tail"))
	got := drain(t, r)
	if len(got) != 1 || got[0].Data != "tail" {
		t.Fatalf("got %+v", got)
	}
}

func TestEmptyStream(t *testing.T) {
	r := NewReader(strings.NewReader(""))
	if _, err := r.Next(); err != io.EOF {
		t.Fatalf("err = %v", err)
	}
}

func TestSpaceAfterColon(t *testing.T) {
	r := NewReader(strings.NewReader("data:no space\ndata: one space\n\n"))
	got := drain(t, r)
	if len(got) != 1 || got[0].Data != "no space\none space" {
		t.Fatalf("got %+v", got)
	}
}
