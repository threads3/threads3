package coding

import (
	"testing"

	"github.com/threads3/framework/schema"
)

func TestDetectAV(t *testing.T) {
	for _, c := range []struct {
		data string
		t    schema.BlockType
		mt   string
	}{
		{"RIFF\x00\x00\x00\x00WAVEfmt ", schema.BlockAudio, "audio/wav"},
		{"ID3\x04\x00\x00\x00\x00\x00\x00\x00\x00", schema.BlockAudio, "audio/mpeg"},
		{"\x00\x00\x00\x18ftypisom\x00\x00", schema.BlockVideo, "video/mp4"},
		{"\x00\x00\x00\x18ftypM4A \x00\x00", schema.BlockAudio, "audio/mp4"},
		{"\x1a\x45\xdf\xa3\x00\x00\x00\x00\x00\x00\x00\x00", schema.BlockVideo, "video/webm"},
		{"plain text, nothing else", "", ""},
	} {
		if got, mt := detectAV([]byte(c.data)); got != c.t || mt != c.mt {
			t.Errorf("%q: %s %s", c.data, got, mt)
		}
	}
}
