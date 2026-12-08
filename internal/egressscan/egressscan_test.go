package egressscan

import (
	"encoding/json"
	"testing"
)

func TestScanPreservesBareIPv6Host(t *testing.T) {
	urls, _ := Scan(json.RawMessage(`{"url":"http://[2001:db8::1]:8080/path"}`))
	if len(urls) != 1 || urls[0] != "http://[2001:db8::1]:8080/path" {
		t.Fatalf("urls %#v", urls)
	}
}

func TestScanTrimsProseClosingBracket(t *testing.T) {
	urls, _ := Scan(json.RawMessage(`{"url":"see [https://example.com/path]"}`))
	if len(urls) != 1 || urls[0] != "https://example.com/path" {
		t.Fatalf("urls %#v", urls)
	}
}
