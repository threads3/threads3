package log

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"
)

// AuditCheckpointData is the data of an audit checkpoint entry. Hash is the
// hash of Entry at the time the checkpoint is signed. Algorithm is currently
// always "ed25519"; Signature is base64 over the domain-separated thread id
// and hash text.
type AuditCheckpointData struct {
	Thread    string    `json:"thread"`
	Entry     string    `json:"entry"`
	Hash      string    `json:"hash"`
	KeyID     string    `json:"key_id,omitempty"`
	Algorithm string    `json:"algorithm"`
	Signature string    `json:"signature"`
	SignedAt  time.Time `json:"signed_at"`
}

// AuditCheckpoint is a signed anchor over one log entry hash.
var AuditCheckpoint = register("audit_checkpoint", func(c AuditCheckpointData) error {
	if c.Thread == "" || c.Entry == "" || c.Hash == "" || c.Algorithm == "" || c.Signature == "" {
		return fmt.Errorf("incomplete checkpoint")
	}
	return nil
})

type hashWire struct {
	ID       string          `json:"id"`
	Parent   string          `json:"parent,omitempty"`
	PrevHash string          `json:"prev_hash,omitempty"`
	Seq      int64           `json:"seq"`
	Time     int64           `json:"time"`
	Type     string          `json:"type"`
	Data     json.RawMessage `json:"data"`
}

// HashEntry returns the canonical SHA-256 hash of e. Data is the compacted
// plaintext JSON before any storage encryption; time uses Unix nanoseconds.
func HashEntry(e Entry) string {
	wire := hashWire{
		ID: e.ID, Parent: e.Parent, PrevHash: e.PrevHash, Seq: e.Seq,
		Time: e.Time.UTC().UnixNano(), Type: e.Type, Data: e.Data,
	}
	raw, err := json.Marshal(wire)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// FillHashes returns entries with missing PrevHash values recomputed in
// sequence order. Entries that already carry a hash are unchanged; use
// VerifyChain to validate them.
func FillHashes(entries []Entry) []Entry {
	out := append([]Entry(nil), entries...)
	hashes := map[string]string{}
	for i := range out {
		if out[i].PrevHash == "" && out[i].Parent != "" {
			out[i].PrevHash = hashes[out[i].Parent]
		}
		hashes[out[i].ID] = HashEntry(out[i])
	}
	return out
}

// VerifyChain verifies parent linkage, sequence order and every stored hash.
// It accepts entries from old logs whose PrevHash is empty and treats their
// recomputed chain as the migration baseline.
func VerifyChain(entries []Entry) error {
	byID := map[string]Entry{}
	hashes := map[string]string{}
	var lastSeq int64 = -1
	for i, e := range entries {
		if e.ID == "" {
			return fmt.Errorf("entry %d has no id", i)
		}
		if _, dup := byID[e.ID]; dup {
			return fmt.Errorf("duplicate entry id %q", e.ID)
		}
		if e.Seq != lastSeq+1 {
			return fmt.Errorf("entry %q has seq %d, want %d", e.ID, e.Seq, lastSeq+1)
		}
		wantPrev := ""
		if e.Parent != "" {
			p, ok := byID[e.Parent]
			if !ok {
				return fmt.Errorf("entry %q has unknown parent %q", e.ID, e.Parent)
			}
			if p.Seq >= e.Seq {
				return fmt.Errorf("entry %q parent %q is not earlier", e.ID, e.Parent)
			}
			wantPrev = hashes[e.Parent]
		}
		if e.PrevHash != "" && e.PrevHash != wantPrev {
			return fmt.Errorf("entry %q prev_hash mismatch", e.ID)
		}
		cp := e
		cp.PrevHash = wantPrev
		hashes[e.ID] = HashEntry(cp)
		if e.PrevHash != "" && hashes[e.ID] == "" {
			return fmt.Errorf("entry %q cannot be hashed", e.ID)
		}
		byID[e.ID] = e
		lastSeq = e.Seq
	}
	return nil
}

// SignCheckpoint creates an unsigned checkpoint entry anchoring the last
// entry of entries. The caller appends it through the log handle.
func SignCheckpoint(private ed25519.PrivateKey, keyID, thread string, entries []Entry) (Entry, error) {
	if len(private) != ed25519.PrivateKeySize {
		return Entry{}, fmt.Errorf("invalid ed25519 private key")
	}
	if thread == "" {
		return Entry{}, fmt.Errorf("cannot checkpoint an empty thread id")
	}
	if len(entries) == 0 {
		return Entry{}, fmt.Errorf("cannot checkpoint an empty log")
	}
	if err := VerifyChain(entries); err != nil {
		return Entry{}, fmt.Errorf("refusing to checkpoint invalid chain: %w", err)
	}
	filled := FillHashes(entries)
	last := filled[len(filled)-1]
	hash := HashEntry(last)
	sig := ed25519.Sign(private, checkpointPayload(thread, hash))
	return AuditCheckpoint.New(AuditCheckpointData{
		Thread: thread, Entry: last.ID, Hash: hash, KeyID: keyID, Algorithm: "ed25519",
		Signature: base64.StdEncoding.EncodeToString(sig), SignedAt: time.Now().UTC(),
	})
}

func checkpointPayload(thread, hash string) []byte {
	return []byte("threads3 audit checkpoint v1\x00" + thread + "\x00" + hash)
}

// VerifyCheckpoint verifies checkpoint against entries and public. The
// checkpoint itself may or may not be included in entries; the anchor entry
// must be present.
func VerifyCheckpoint(public ed25519.PublicKey, checkpoint Entry, entries []Entry, thread string) error {
	if len(public) != ed25519.PublicKeySize {
		return fmt.Errorf("invalid ed25519 public key")
	}
	data, err := AuditCheckpoint.Decode(checkpoint)
	if err != nil {
		return err
	}
	if data.Algorithm != "ed25519" {
		return fmt.Errorf("unsupported checkpoint algorithm %q", data.Algorithm)
	}
	if data.Thread == "" || data.Thread != thread {
		return fmt.Errorf("checkpoint thread mismatch")
	}
	byID := map[string]Entry{}
	for _, e := range FillHashes(entries) {
		byID[e.ID] = e
	}
	anchor, ok := byID[data.Entry]
	if !ok {
		return fmt.Errorf("checkpoint anchor %q is absent", data.Entry)
	}
	if HashEntry(anchor) != data.Hash {
		return fmt.Errorf("checkpoint hash mismatch for entry %q", data.Entry)
	}
	sig, err := base64.StdEncoding.DecodeString(data.Signature)
	if err != nil {
		return fmt.Errorf("invalid checkpoint signature encoding")
	}
	if !ed25519.Verify(public, checkpointPayload(thread, data.Hash), sig) {
		return fmt.Errorf("invalid checkpoint signature")
	}
	return nil
}

// ExportChain returns entries as canonical JSON lines after verifying their
// hash chain. It is the stable audit export representation.
func ExportChain(entries []Entry) ([]byte, error) {
	if err := VerifyChain(entries); err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	for _, e := range FillHashes(entries) {
		var data bytes.Buffer
		if err := json.Compact(&data, e.Data); err != nil {
			return nil, err
		}
		e.Data = data.Bytes()
		line, err := json.Marshal(e)
		if err != nil {
			return nil, err
		}
		buf.Write(line)
		buf.WriteByte('\n')
	}
	return buf.Bytes(), nil
}
