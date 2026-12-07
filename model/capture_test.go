package model

import (
	"context"
	"net/http"
	"strings"
	"testing"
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
