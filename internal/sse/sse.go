// Package sse implements a minimal Server-Sent Events reader: event/data
// fields, multi-line data, comments and blank-line dispatch.
package sse

import (
	"bufio"
	"io"
	"strings"
)

// Event is a single dispatched SSE event.
type Event struct {
	// Event is the value of the "event:" field; empty when absent.
	Event string
	// Data is the concatenation of all "data:" lines, joined with "\n".
	Data string
}

// Reader parses an SSE stream.
type Reader struct {
	r *bufio.Reader
	// pending holds the event being accumulated.
	event   strings.Builder
	data    strings.Builder
	hasData bool
	eof     bool
}

// NewReader returns a Reader over r.
func NewReader(r io.Reader) *Reader {
	return &Reader{r: bufio.NewReader(r)}
}

// Next returns the next dispatched event, or io.EOF at end of stream.
// A partially accumulated event is flushed when the stream ends.
func (r *Reader) Next() (Event, error) {
	for {
		line, err := r.r.ReadString('\n')
		if err != nil {
			if err == io.EOF {
				// Flush a trailing unterminated line, then any pending event.
				if line != "" {
					r.consume(strings.TrimRight(line, "\r\n"))
					continue
				}
				if ev, ok := r.dispatch(); ok {
					return ev, nil
				}
				return Event{}, io.EOF
			}
			return Event{}, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if ev, ok := r.dispatch(); ok {
				return ev, nil
			}
			continue
		}
		r.consume(line)
	}
}

// consume processes one non-empty line.
func (r *Reader) consume(line string) {
	if strings.HasPrefix(line, ":") {
		return // comment
	}
	field, value, _ := strings.Cut(line, ":")
	value = strings.TrimPrefix(value, " ")
	switch field {
	case "event":
		r.event.Reset()
		r.event.WriteString(value)
	case "data":
		if r.hasData {
			r.data.WriteByte('\n')
		}
		r.data.WriteString(value)
		r.hasData = true
	default:
		// id, retry and unknown fields are not needed by the model adapters.
	}
}

// dispatch emits the pending event on a blank line, if any data arrived.
func (r *Reader) dispatch() (Event, bool) {
	if !r.hasData && r.event.Len() == 0 {
		return Event{}, false
	}
	ev := Event{Event: r.event.String(), Data: r.data.String()}
	r.event.Reset()
	r.data.Reset()
	r.hasData = false
	return ev, true
}
