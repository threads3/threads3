package bedrock

import (
	"bytes"
	"io"
	"testing"
)

func FuzzEventStreamFrame(f *testing.F) {
	f.Add(encodeFrame(map[string]string{
		":event-type":   "contentBlockDelta",
		":message-type": "event",
		":content-type": "application/json",
	}, []byte(`{"delta":{"text":"hi"}}`)))
	f.Add(encodeFrame(nil, nil))
	f.Add([]byte{0, 0, 0, 16, 0, 0, 0, 0})
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, data []byte) {
		fr := newFrameReader(bytes.NewReader(data))
		for {
			_, err := fr.next()
			if err == io.EOF || err != nil {
				break
			}
		}
		_, _ = parseHeaders(data)
	})
}
