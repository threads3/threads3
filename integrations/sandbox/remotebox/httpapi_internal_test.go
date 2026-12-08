package remotebox

import (
	"bytes"
	"strings"
	"testing"
)

func TestReadFileBytesLimitRejectsOverflow(t *testing.T) {
	if data, err := readFileBytesLimit(bytes.NewReader(make([]byte, (4<<20)+1)), "testbox", 4<<20); err == nil || !strings.Contains(err.Error(), "exceeds the 4 MiB read limit") || data != nil {
		t.Fatalf("oversized read len=%d, %v", len(data), err)
	}
	if data, err := readFileBytesLimit(bytes.NewReader(make([]byte, 4<<20)), "testbox", 4<<20); err != nil || len(data) != 4<<20 {
		t.Fatalf("exact-limit read len=%d, %v", len(data), err)
	}
}
