package deep_test

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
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
		a, err := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(), deep.WithBackend(deep.FilesystemBackend(dir)))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.Invoke(context.Background(), "t", agentkit.Prompt("look")); err != nil {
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
