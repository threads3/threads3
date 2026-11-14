package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

func TestToolStateKV(t *testing.T) {
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	e, err := New(context.Background(), Config{
		Store:        st,
		DefaultModel: "fake",
		Models:       map[string]model.Model{"fake": fake.New(fake.Config{})},
		Tools:        tool.NewRegistry(),
		Workdir:      t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()

	ctx := context.Background()
	if got, err := e.loadInterpState(ctx, "s1", "t1"); err != nil || got != nil {
		t.Fatalf("initial load: %s %v", got, err)
	}
	if err := e.transact(ctx, func(tx store.Tx) error {
		return e.saveInterpStateTx(ctx, tx, "s1", "t1", json.RawMessage(`{"count":1}`))
	}); err != nil {
		t.Fatal(err)
	}
	got, err := e.loadInterpState(ctx, "s1", "t1")
	if err != nil || string(got) != `{"count":1}` {
		t.Fatalf("after save: %s %v", got, err)
	}
	if other, err := e.loadInterpState(ctx, "s1", "t2"); err != nil || other != nil {
		t.Fatalf("isolated task: %s %v", other, err)
	}

	oversize := json.RawMessage(`"` + strings.Repeat("x", maxToolStateValue) + `"`)
	if err := checkInterpState(oversize); err == nil || !bytes.Contains([]byte(err.Error()), []byte("64 KiB")) {
		t.Fatalf("expected 64 KiB error, got %v", err)
	}
}
