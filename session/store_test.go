package session_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/session"
	"github.com/threads3/threads3/session/sessiontest"
)

func TestMemoryContract(t *testing.T) {
	sessiontest.Run(t, func(*testing.T) session.Store { return session.NewMemory() })
}

func TestJSONLContract(t *testing.T) {
	sessiontest.Run(t, func(t *testing.T) session.Store { return session.NewJSONL(t.TempDir()) })
}

func logFile(dir, id string) string { return filepath.Join(dir, id, "session.v1.jsonl") }

func TestJSONLTornTail(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st := session.NewJSONL(dir)
	h, err := st.Create(ctx, session.Header{ID: "s"})
	if err != nil {
		t.Fatal(err)
	}
	out, err := h.Append(ctx, sessiontest.Msg(schema.RoleUser, "q"), sessiontest.Msg(schema.RoleAssistant, "a"))
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	// a crash in the middle of an append leaves an unterminated line
	f, err := os.OpenFile(logFile(dir, "s"), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"id":"torn","seq":2,"ty`); err != nil {
		t.Fatal(err)
	}
	f.Close()

	r, err := st.Open(ctx, "s", session.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := session.All(ctx, r); err != nil || len(got) != 2 {
		t.Fatalf("reader over a torn tail: %d entries, %v", len(got), err)
	}
	r.Close()

	w, err := st.Open(ctx, "s", session.ReadWrite)
	if err != nil {
		t.Fatal(err)
	}
	next, err := w.Append(ctx, sessiontest.Msg(schema.RoleUser, "q2"))
	if err != nil || next[0].Seq != 2 || next[0].Parent != out[1].ID {
		t.Fatalf("append after a torn tail: %+v %v", next, err)
	}
	w.Close()
	data, _ := os.ReadFile(logFile(dir, "s"))
	if strings.Contains(string(data), "torn") || strings.Count(string(data), "\n") != 4 {
		t.Fatalf("torn tail not truncated:\n%s", data)
	}
}

func TestJSONLCorruptLine(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st := session.NewJSONL(dir)
	h, _ := st.Create(ctx, session.Header{ID: "s"})
	h.Append(ctx, sessiontest.Msg(schema.RoleUser, "q"))
	h.Close()
	f, _ := os.OpenFile(logFile(dir, "s"), os.O_WRONLY|os.O_APPEND, 0)
	f.WriteString("not json\n")
	f.Close()
	if _, err := st.Open(ctx, "s", session.ReadOnly); !errors.Is(err, session.ErrCorrupt) {
		t.Fatalf("Open of a corrupt log: %v, want ErrCorrupt", err)
	}
}

func TestJSONLFutureVersion(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st := session.NewJSONL(dir)
	h, _ := st.Create(ctx, session.Header{ID: "s"})
	h.Close()
	if err := os.WriteFile(filepath.Join(dir, "s", "session.v99.jsonl"), []byte(`{"type":"session","id":"s","version":99}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Open(ctx, "s", session.ReadOnly); !errors.Is(err, session.ErrFutureVersion) {
		t.Fatalf("Open of a newer log: %v, want ErrFutureVersion", err)
	}
}

func TestJSONLWritersAcrossStores(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("file locks need flock")
	}
	ctx := context.Background()
	dir := t.TempDir()
	a, b := session.NewJSONL(dir), session.NewJSONL(dir) // as two processes would
	h, err := a.Create(ctx, session.Header{ID: "s"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Open(ctx, "s", session.ReadWrite); !errors.Is(err, session.ErrAlreadyOwned) {
		t.Fatalf("writer in another store: %v, want ErrAlreadyOwned", err)
	}
	if err := b.Delete(ctx, "s"); !errors.Is(err, session.ErrAlreadyOwned) {
		t.Fatalf("Delete from another store: %v, want ErrAlreadyOwned", err)
	}
	h.Append(ctx, sessiontest.Msg(schema.RoleUser, "q"))
	r, err := b.Open(ctx, "s", session.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := session.All(ctx, r); len(got) != 1 {
		t.Fatalf("reader in another store sees %d entries", len(got))
	}
	r.Close()
	h.Close()
	w, err := b.Open(ctx, "s", session.ReadWrite)
	if err != nil {
		t.Fatalf("writer after the first closed: %v", err)
	}
	w.Close()
}

// Extension types are validated like the built-in ones.
var planType = session.Register("sessiontest.plan", func(p struct {
	Steps []string `json:"steps"`
}) error {
	if len(p.Steps) == 0 {
		return errors.New("empty plan")
	}
	return nil
})

func TestRegisteredTypes(t *testing.T) {
	ctx := context.Background()
	h, _ := session.NewMemory().Create(ctx, session.Header{})
	defer h.Close()
	if _, err := h.Append(ctx, session.Entry{Type: planType.Name(), Data: []byte(`{"steps":[]}`)}); !errors.Is(err, session.ErrInvalid) {
		t.Fatalf("invalid extension entry: %v", err)
	}
	if _, err := h.Append(ctx, session.Entry{Type: planType.Name(), Data: []byte(`{"steps":["a"]}`)}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"plan", "Plan.x", "a..b", "message"} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("Register(%q) did not panic", name)
				}
			}()
			session.Register[struct{}](name, nil)
		}()
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Error("duplicate Register did not panic")
			}
		}()
		session.Register[struct{}]("sessiontest.plan", nil)
	}()
}
