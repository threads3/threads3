package bedrock

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
)

// frame is one decoded application/vnd.amazon.eventstream message.
type frame struct {
	headers map[string]string // string-valued headers (:event-type, …)
	payload []byte
}

// maxFrame bounds one message (the service sends small JSON events).
const maxFrame = 16 << 20

// frameReader decodes eventstream messages: prelude (total length,
// headers length, CRC32 of the 8 bytes), headers, payload, message CRC32.
type frameReader struct{ r *bufio.Reader }

func newFrameReader(r io.Reader) *frameReader { return &frameReader{r: bufio.NewReader(r)} }

func (f *frameReader) next() (frame, error) {
	var prelude [12]byte
	if _, err := io.ReadFull(f.r, prelude[:]); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return frame{}, fmt.Errorf("eventstream: truncated prelude")
		}
		return frame{}, err // io.EOF between messages = end of stream
	}
	total := binary.BigEndian.Uint32(prelude[0:4])
	hlen := binary.BigEndian.Uint32(prelude[4:8])
	if crc32.ChecksumIEEE(prelude[:8]) != binary.BigEndian.Uint32(prelude[8:12]) {
		return frame{}, fmt.Errorf("eventstream: prelude checksum mismatch")
	}
	if total < 16 || total > maxFrame || hlen > total-16 {
		return frame{}, fmt.Errorf("eventstream: bad lengths (total %d, headers %d)", total, hlen)
	}
	rest := make([]byte, total-12)
	if _, err := io.ReadFull(f.r, rest); err != nil {
		return frame{}, fmt.Errorf("eventstream: truncated message: %w", err)
	}
	body, crc := rest[:len(rest)-4], binary.BigEndian.Uint32(rest[len(rest)-4:])
	h := crc32.NewIEEE()
	h.Write(prelude[:])
	h.Write(body)
	if h.Sum32() != crc {
		return frame{}, fmt.Errorf("eventstream: message checksum mismatch")
	}
	headers, err := parseHeaders(body[:hlen])
	if err != nil {
		return frame{}, err
	}
	return frame{headers: headers, payload: body[hlen:]}, nil
}

// parseHeaders reads typed headers, keeping the string ones.
func parseHeaders(b []byte) (map[string]string, error) {
	out := map[string]string{}
	for len(b) > 0 {
		n := int(b[0])
		if len(b) < 2+n {
			return nil, fmt.Errorf("eventstream: bad header")
		}
		name := string(b[1 : 1+n])
		typ := b[1+n]
		b = b[2+n:]
		size := 0
		switch typ {
		case 0, 1: // bool true / false
		case 2:
			size = 1
		case 3:
			size = 2
		case 4:
			size = 4
		case 5, 8: // int64, timestamp
			size = 8
		case 9: // uuid
			size = 16
		case 6, 7: // bytes, string
			if len(b) < 2 {
				return nil, fmt.Errorf("eventstream: bad header %q", name)
			}
			l := int(binary.BigEndian.Uint16(b))
			if len(b) < 2+l {
				return nil, fmt.Errorf("eventstream: bad header %q", name)
			}
			if typ == 7 {
				out[name] = string(b[2 : 2+l])
			}
			b = b[2+l:]
			continue
		default:
			return nil, fmt.Errorf("eventstream: header %q of unknown type %d", name, typ)
		}
		if len(b) < size {
			return nil, fmt.Errorf("eventstream: bad header %q", name)
		}
		b = b[size:]
	}
	return out, nil
}

// encodeFrame builds a message with string headers (tests).
func encodeFrame(headers map[string]string, payload []byte) []byte {
	var hb []byte
	for k, v := range headers {
		hb = append(hb, byte(len(k)))
		hb = append(hb, k...)
		hb = append(hb, 7)
		hb = binary.BigEndian.AppendUint16(hb, uint16(len(v)))
		hb = append(hb, v...)
	}
	total := 12 + len(hb) + len(payload) + 4
	msg := binary.BigEndian.AppendUint32(nil, uint32(total))
	msg = binary.BigEndian.AppendUint32(msg, uint32(len(hb)))
	msg = binary.BigEndian.AppendUint32(msg, crc32.ChecksumIEEE(msg[:8]))
	msg = append(msg, hb...)
	msg = append(msg, payload...)
	return binary.BigEndian.AppendUint32(msg, crc32.ChecksumIEEE(msg))
}
