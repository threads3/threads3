package bedrock

import (
	"bytes"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

// AWS Signature Version 4 test suite, get-vanilla.
func TestSignVanilla(t *testing.T) {
	req, _ := http.NewRequest("GET", "https://example.amazonaws.com/", nil)
	sign(req, nil, Credentials{AccessKeyID: "AKIDEXAMPLE", SecretAccessKey: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"},
		"us-east-1", "service", time.Date(2015, 8, 30, 12, 36, 0, 0, time.UTC))
	want := "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, SignedHeaders=host;x-amz-date, Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31"
	if got := req.Header.Get("Authorization"); got != want {
		t.Fatalf("authorization:\n got %s\nwant %s", got, want)
	}
}

func TestCanonicalURIEncodesTwice(t *testing.T) {
	req, _ := http.NewRequest("POST", "https://bedrock-runtime.us-east-1.amazonaws.com/", nil)
	req.URL.Path, req.URL.RawPath = "/model/anthropic.claude-v1:0/converse-stream", "/model/anthropic.claude-v1%3A0/converse-stream"
	if got := canonicalURI(req); got != "/model/anthropic.claude-v1%253A0/converse-stream" {
		t.Fatal(got)
	}
	sign(req, []byte("{}"), Credentials{AccessKeyID: "A", SecretAccessKey: "S", SessionToken: "T"}, "us-east-1", "bedrock", time.Now())
	if req.Header.Get("x-amz-security-token") != "T" || !strings.Contains(req.Header.Get("Authorization"), "SignedHeaders=host;x-amz-date;x-amz-security-token,") {
		t.Fatal(req.Header)
	}
}

func TestEventStreamRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	buf.Write(encodeFrame(map[string]string{":event-type": "contentBlockDelta", ":message-type": "event"}, []byte(`{"x":1}`)))
	buf.Write(encodeFrame(map[string]string{":event-type": "messageStop"}, []byte(`{}`)))
	r := newFrameReader(&buf)
	f, err := r.next()
	if err != nil || f.headers[":event-type"] != "contentBlockDelta" || string(f.payload) != `{"x":1}` {
		t.Fatal(f, err)
	}
	if f, err = r.next(); err != nil || f.headers[":event-type"] != "messageStop" {
		t.Fatal(f, err)
	}
	if _, err = r.next(); err != io.EOF {
		t.Fatal(err)
	}
	bad := encodeFrame(map[string]string{"a": "b"}, []byte("payload"))
	bad[len(bad)-6] ^= 0xff
	if _, err := newFrameReader(bytes.NewReader(bad)).next(); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatal(err)
	}
}
