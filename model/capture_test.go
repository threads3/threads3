package model

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestCaptureErrorRedactsQuery(t *testing.T) {
	c := &Capture{}
	ctx := WithCapture(context.Background(), c)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://127.0.0.1:1/path?token=secret", nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = CaptureDo(ctx, http.DefaultClient, req, nil)
	if err == nil {
		t.Fatal("expected transport error")
	}
	attempts := c.Attempts()
	if len(attempts) != 1 || attempts[0].Error == "" {
		t.Fatalf("%+v", attempts)
	}
	if strings.Contains(attempts[0].Error, "token=secret") {
		t.Fatalf("query credential exposed: %s", attempts[0].Error)
	}
}

func capturedBody(input string) (*Capture, io.ReadCloser) {
	c := &Capture{}
	a := &Attempt{StartedAt: time.Now()}
	body := &teeBody{ReadCloser: io.NopCloser(strings.NewReader(input)), c: c, a: a}
	c.attempts = append(c.attempts, a)
	c.open = append(c.open, body)
	return c, body
}

func TestCaptureStreamSnapshots(t *testing.T) {
	input := "first" + strings.Repeat("x", CaptureLimit)
	c, body := capturedBody(input)
	buf := make([]byte, 5)
	if _, err := io.ReadFull(body, buf); err != nil {
		t.Fatal(err)
	}
	prefix := c.Attempts()[0]
	if _, err := io.Copy(io.Discard, body); err != nil {
		t.Fatal(err)
	}
	if err := body.Close(); err != nil {
		t.Fatal(err)
	}
	if prefix.Response != "first" || prefix.ResponseBytes != 5 || prefix.ResponseTruncated {
		t.Fatal("partial response changed after later reads")
	}
	final := c.Attempts()[0]
	if final.Response != input[:CaptureLimit] || final.ResponseBytes != len(input) || !final.ResponseTruncated {
		t.Fatal("truncated response lost its prefix or full byte count")
	}
}

func BenchmarkCaptureStream(b *testing.B) {
	input := strings.Repeat("data: payload\n\n", 32768)
	buf := make([]byte, 160)
	b.SetBytes(int64(len(input)))
	b.ReportAllocs()
	for b.Loop() {
		c, body := capturedBody(input)
		for {
			if _, err := body.Read(buf); err != nil {
				if err != io.EOF {
					b.Fatal(err)
				}
				break
			}
		}
		if err := body.Close(); err != nil {
			b.Fatal(err)
		}
		if c.Attempts()[0].Response != input {
			b.Fatal("response changed")
		}
	}
}
