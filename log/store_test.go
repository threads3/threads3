package log_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/log/logtest"
	"github.com/threads3/threads3/schema"
)

func TestMemoryContract(t *testing.T) {
	logtest.Run(t, func(*testing.T) log.Store { return log.NewMemory() })
}

func TestJSONLContract(t *testing.T) {
	logtest.Run(t, func(t *testing.T) log.Store { return log.NewJSONL(t.TempDir()) })
}

func logFile(dir, id string) string { return filepath.Join(dir, id, "session.v2.jsonl") }

func TestMemoryRangeReader(t *testing.T) {
	ctx := context.Background()
	st := log.NewMemory()
	ranged, ok := st.(log.RangeReader)
	if !ok {
		t.Fatal("memory store does not implement RangeReader")
	}
	h, err := st.Create(ctx, log.Header{ID: "ranged"})
	if err != nil {
		t.Fatal(err)
	}
	appended, err := h.Append(ctx,
		logtest.Msg(schema.RoleUser, "one"),
		logtest.Msg(schema.RoleAssistant, "two"),
		logtest.Msg(schema.RoleUser, "three"),
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	entries, err := ranged.ReadEntries(ctx, "ranged", 1, 1)
	if err != nil || len(entries) != 1 || entries[0].ID != appended[1].ID || entries[0].Seq != 1 {
		t.Fatalf("bounded range: %+v, %v", entries, err)
	}
	entries, err = ranged.ReadEntries(ctx, "ranged", -1, 0)
	if err != nil || len(entries) != 3 || entries[0].ID != appended[0].ID || entries[2].ID != appended[2].ID {
		t.Fatalf("full range after negative cursor: %d entries, %v", len(entries), err)
	}
	entries, err = ranged.ReadEntries(ctx, "ranged", 3, 10)
	if err != nil || len(entries) != 0 {
		t.Fatalf("end cursor: %d entries, %v", len(entries), err)
	}
	if _, err := ranged.ReadEntries(ctx, "missing", 0, 1); !errors.Is(err, log.ErrNotFound) {
		t.Fatalf("missing thread: %v, want ErrNotFound", err)
	}
}

func TestForkValidatesBeforeCreatingDestination(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st := log.NewJSONL(dir)
	h, err := st.Create(ctx, log.Header{ID: "src"})
	if err != nil {
		t.Fatal(err)
	}
	out, err := h.Append(ctx, logtest.Msg(schema.RoleUser, "q"))
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	unknown := `{"id":"unknown1","parent":"` + out[0].ID + `","seq":1,"time":"2026-01-01T00:00:00Z","type":"unregistered.test","data":{}}`
	f, err := os.OpenFile(logFile(dir, "src"), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("[" + unknown + "]\n"); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	src, err := st.Open(ctx, "src", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	if _, err := log.Fork(ctx, st, src, "", log.Header{ID: "child"}); !errors.Is(err, log.ErrUnknownType) {
		t.Fatalf("fork unknown entry: %v", err)
	}
	if _, err := st.Stat(ctx, "child"); !errors.Is(err, log.ErrNotFound) {
		t.Fatalf("failed fork left destination: %v", err)
	}
}

func TestJSONLTornTail(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st := log.NewJSONL(dir)
	h, err := st.Create(ctx, log.Header{ID: "s"})
	if err != nil {
		t.Fatal(err)
	}
	out, err := h.Append(ctx, logtest.Msg(schema.RoleUser, "q"), logtest.Msg(schema.RoleAssistant, "a"))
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

	r, err := st.Open(ctx, "s", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := log.All(ctx, r); err != nil || len(got) != 2 {
		t.Fatalf("reader over a torn tail: %d entries, %v", len(got), err)
	}
	r.Close()

	w, err := st.Open(ctx, "s", log.ReadWrite)
	if err != nil {
		t.Fatal(err)
	}
	next, err := w.Append(ctx, logtest.Msg(schema.RoleUser, "q2"))
	if err != nil || next[0].Seq != 2 || next[0].Parent != out[1].ID {
		t.Fatalf("append after a torn tail: %+v %v", next, err)
	}
	w.Close()
	data, _ := os.ReadFile(logFile(dir, "s"))
	if strings.Contains(string(data), "torn") || strings.Count(string(data), "\n") != 3 {
		t.Fatalf("torn tail not truncated:\n%s", data)
	}
}

func TestJSONLCorruptLine(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st := log.NewJSONL(dir)
	h, _ := st.Create(ctx, log.Header{ID: "s"})
	h.Append(ctx, logtest.Msg(schema.RoleUser, "q"))
	h.Close()
	f, _ := os.OpenFile(logFile(dir, "s"), os.O_WRONLY|os.O_APPEND, 0)
	f.WriteString("not json\n")
	f.Close()
	if _, err := st.Open(ctx, "s", log.ReadOnly); !errors.Is(err, log.ErrCorrupt) {
		t.Fatalf("Open of a corrupt log: %v, want ErrCorrupt", err)
	}
}

func TestJSONLFutureVersion(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st := log.NewJSONL(dir)
	h, _ := st.Create(ctx, log.Header{ID: "s"})
	h.Close()
	if err := os.WriteFile(filepath.Join(dir, "s", "session.v99.jsonl"), []byte(`{"type":"session","id":"s","version":99}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Open(ctx, "s", log.ReadOnly); !errors.Is(err, log.ErrFutureVersion) {
		t.Fatalf("Open of a newer log: %v, want ErrFutureVersion", err)
	}
}

func TestJSONLWritersAcrossStores(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("file locks need flock")
	}
	ctx := context.Background()
	dir := t.TempDir()
	a, b := log.NewJSONL(dir), log.NewJSONL(dir) // as two processes would
	h, err := a.Create(ctx, log.Header{ID: "s"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Open(ctx, "s", log.ReadWrite); !errors.Is(err, log.ErrAlreadyOwned) {
		t.Fatalf("writer in another store: %v, want ErrAlreadyOwned", err)
	}
	if err := b.Delete(ctx, "s"); !errors.Is(err, log.ErrAlreadyOwned) {
		t.Fatalf("Delete from another store: %v, want ErrAlreadyOwned", err)
	}
	h.Append(ctx, logtest.Msg(schema.RoleUser, "q"))
	r, err := b.Open(ctx, "s", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := log.All(ctx, r); len(got) != 1 {
		t.Fatalf("reader in another store sees %d entries", len(got))
	}
	r.Close()
	h.Close()
	w, err := b.Open(ctx, "s", log.ReadWrite)
	if err != nil {
		t.Fatalf("writer after the first closed: %v", err)
	}
	w.Close()
}

// Extension types are validated like the built-in ones.
var planType = log.Register("logtest.plan", func(p struct {
	Steps []string `json:"steps"`
}) error {
	if len(p.Steps) == 0 {
		return errors.New("empty plan")
	}
	return nil
})

func TestRegisteredTypes(t *testing.T) {
	ctx := context.Background()
	h, _ := log.NewMemory().Create(ctx, log.Header{})
	defer h.Close()
	if _, err := h.Append(ctx, log.Entry{Type: planType.Name(), Data: []byte(`{"steps":[]}`)}); !errors.Is(err, log.ErrInvalid) {
		t.Fatalf("invalid extension entry: %v", err)
	}
	if _, err := h.Append(ctx, log.Entry{Type: planType.Name(), Data: []byte(`{"steps":["a"]}`)}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"plan", "Plan.x", "a..b", "message"} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("Register(%q) did not panic", name)
				}
			}()
			log.Register[struct{}](name, nil)
		}()
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Error("duplicate Register did not panic")
			}
		}()
		log.Register[struct{}]("logtest.plan", nil)
	}()
}
