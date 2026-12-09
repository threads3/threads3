package deep_test

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/model/router"
	"github.com/threads3/threads3/schema"
)

// read_file returns images as image blocks; a model without image support
// sees a note instead (UnsupportedContent in the default stack).
func TestReadFileImagesAndUnsupportedContent(t *testing.T) {
	png := []byte("\x89PNG\r\n\x1a\n" + strings.Repeat("\x00", 32))
	for _, images := range []bool{true, false} {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "chart.png"), png, 0o644); err != nil {
			t.Fatal(err)
		}
		m := fake.New(fake.Config{Capabilities: model.Capabilities{Images: images},
			Steps: []fake.Step{call("r1", "read_file", `{"file_path":"/chart.png"}`), text("seen")}})
		a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithBackend(deep.FilesystemBackend(dir)))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.Invoke(context.Background(), "t", deep.Prompt("look")); err != nil {
			t.Fatal(err)
		}
		var kinds []schema.BlockType
		for _, msg := range m.Requests()[1].Messages {
			for _, bl := range msg.Content {
				for _, sub := range bl.Content {
					kinds = append(kinds, sub.Type)
				}
			}
		}
		if images != slices.Contains(kinds, schema.BlockImage) {
			t.Fatalf("images=%v: tool result blocks %v", images, kinds)
		}
	}
}

// A failover chain advertises the union of its media capabilities while still
// skipping candidates that cannot serve a particular request. This keeps the
// unsupported-content filter from erasing an image before an image-capable
// backup can inspect it.
func TestFailoverPreservesImageForCapableBackup(t *testing.T) {
	primary := fake.New(fake.Config{Capabilities: model.Capabilities{Tools: true},
		Steps: []fake.Step{text("primary should not see this")}})
	backup := fake.New(fake.Config{Capabilities: model.Capabilities{Tools: true, Images: true},
		Steps: []fake.Step{text("image understood")}})
	a, err := deep.New(router.Failover(primary, backup), deep.WithoutGeneralPurpose())
	if err != nil {
		t.Fatal(err)
	}
	userImg := schema.Message{Role: schema.RoleUser, Content: []schema.Block{
		{Type: schema.BlockText, Text: "inspect the screenshot"},
		{Type: schema.BlockImage, MediaType: "image/png", Data: []byte("png")},
	}}
	if res, err := a.Invoke(context.Background(), "failover-image", deep.UserMessages(userImg)); err != nil || res.Text() != "image understood" {
		t.Fatalf("Invoke text=%q err=%v", res.Text(), err)
	}
	if got := len(primary.Requests()); got != 0 {
		t.Fatalf("text-only primary requests = %d, want 0", got)
	}
	reqs := backup.Requests()
	if len(reqs) != 1 {
		t.Fatalf("backup requests = %d, want 1", len(reqs))
	}
	found := false
	for _, msg := range reqs[0].Messages {
		for _, block := range msg.Content {
			if block.Type == schema.BlockImage && len(block.Data) != 0 {
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("backup request lost the image block: %+v", reqs[0].Messages)
	}
}
