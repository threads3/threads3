package session

import (
	"encoding/json"
	"testing"
)

func TestSealOpenRoundtrip(t *testing.T) {
	st := &SQLStore{}
	WithSQLKey([]byte("0123456789abcdef0123456789abcdef"))(st)
	in := json.RawMessage(`{"id":"m1","role":"user"}`)
	sealed, err := st.seal(in)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("sealed: %s", sealed)
	out, err := st.open(sealed)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if string(out) != string(in) {
		t.Fatalf("roundtrip: %s vs %s", out, in)
	}
}
