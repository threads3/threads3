package sqlite_test

import (
	"context"
	"strings"
	"testing"

	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/session"
)

// encrypted session entries: payloads sealed at rest, transparent reads.
func TestSessionSQLKeySealsEntries(t *testing.T) {
	db := openSessionDB(t)
	key := []byte("0123456789abcdef0123456789abcdef")
	st, err := session.NewSQL(db, session.SQLite, "enc", session.WithSQLKey(key))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	h, err := st.Create(ctx, session.Header{ID: "s1"})
	if err != nil {
		t.Fatal(err)
	}
	msg := schema.Message{ID: "m1", Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "secret text"}}}
	e := session.Message.MustNew(msg)
	if _, err := h.Append(ctx, e); err != nil {
		t.Fatal(err)
	}
	h.Close()

	// at rest: the payload is sealed, the type stays plaintext
	var data, typ string
	if err := db.QueryRow(`SELECT data, type FROM kernel_session_entries WHERE scope='enc' AND session_id='s1'`).Scan(&data, &typ); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(data, "secret text") {
		t.Fatalf("plaintext at rest: %s", data)
	}
	if !strings.HasPrefix(data, `"enc1:`) {
		t.Fatalf("no seal marker: %s", data[:40])
	}
	if typ != "message" {
		t.Fatalf("type encrypted too: %s", typ)
	}

	// reads decrypt transparently
	h2, err := st.Open(ctx, "s1", session.ReadWrite)
	if err != nil {
		t.Fatal(err)
	}
	defer h2.Close()
	es, err := h2.Read(ctx, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(es) != 1 || !strings.Contains(string(es[0].Data), "secret text") {
		t.Fatalf("read: %v", es)
	}

	// a wrong key fails to open the entry
	st2, _ := session.NewSQL(db, session.SQLite, "enc", session.WithSQLKey([]byte("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")))
	// failing at Open (its sync reads the entries) or at Read both count
	h3, err := st2.Open(ctx, "s1", session.ReadOnly)
	if err == nil {
		defer h3.Close()
		if _, err := h3.Read(ctx, 0, 0); err == nil {
			t.Fatal("wrong key read the entries")
		}
	}

	// a plaintext store still reads entries written without the marker
	st3, _ := session.NewSQL(db, session.SQLite, "enc")
	h4, err := st3.Create(ctx, session.Header{ID: "s2"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h4.Append(ctx, session.Message.MustNew(msg)); err != nil {
		t.Fatal(err)
	}
	h4.Close()
	st4, _ := session.NewSQL(db, session.SQLite, "enc", session.WithSQLKey(key))
	h5, err := st4.Open(ctx, "s2", session.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	defer h5.Close()
	es, err = h5.Read(ctx, 0, 0)
	if err != nil || len(es) != 1 {
		t.Fatalf("plaintext entry under a keyed store: %v %v", es, err)
	}
	}
