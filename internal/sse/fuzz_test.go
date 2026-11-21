package sse

import (
	"bytes"
	"io"
	"testing"
)

func FuzzReader(f *testing.F) {
	f.Add([]byte("event: message\ndata: hello\n\n"))
	f.Add([]byte("data: line1\ndata: line2\r\n\r\n"))
	f.Add([]byte(": comment\n\n: another\ndata: x"))
	f.Add([]byte("event: only\n\n"))
	f.Add([]byte("id: 1\nretry: 1000\ndata:\n\n"))
	f.Add([]byte(""))

	f.Fuzz(func(t *testing.T, data []byte) {
		r := NewReader(bytes.NewReader(data))
		for {
			_, err := r.Next()
			if err == io.EOF {
				return
			}
			if err != nil {
				return
			}
		}
	})
}
