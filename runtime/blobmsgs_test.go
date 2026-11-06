package runtime_test

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"

	"github.com/threads3/framework/blob"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// Large media in messages live in the blob store: the stored message keeps
// only the ref, the model and API readers get the bytes back.
func TestMediaOffloadedToBlobs(t *testing.T) {
	st := testStore(t)
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("seen")}}})
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: st, DefaultModel: "fake", Models: map[string]model.Model{"fake": fm},
		Tools: regWith(t), Workdir: t.TempDir(), Retry: fastRetry(),
		Blobs: blob.Open(filepath.Join(t.TempDir(), "blobs")),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	big := append([]byte("%PDF-1.7\n"), bytes.Repeat([]byte("x"), 70<<10)...)
	small := []byte("\x89PNG\r\n\x1a\nsmall")
	in := []schema.Block{{Type: schema.BlockText, Text: "read"},
		{Type: schema.BlockDocument, MediaType: "application/pdf", Data: big, Name: "a.pdf"},
		{Type: schema.BlockImage, MediaType: "image/png", Data: small}}
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef(), Input: in})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	var raw []store.MessageRecord
	_ = st.Transact(context.Background(), func(tx store.Tx) error {
		raw, err = tx.Messages().List(context.Background(), "local", ref.RunID)
		return err
	})
	doc, img := raw[0].Message.Content[1], raw[0].Message.Content[2]
	if doc.Ref == "" || len(doc.Data) != 0 || img.Ref != "" || len(img.Data) != len(small) {
		t.Fatalf("stored: doc ref=%q len=%d img ref=%q len=%d", doc.Ref, len(doc.Data), img.Ref, len(img.Data))
	}
	got := fm.Requests()[0].Messages[0].Content[1]
	if !bytes.Equal(got.Data, big) {
		t.Fatalf("model got %d bytes", len(got.Data))
	}
	v, _ := e.Get(context.Background(), ref.RunID)
	if !bytes.Equal(v.Messages[0].Message.Content[1].Data, big) {
		t.Fatal("run view not restored")
	}
}
