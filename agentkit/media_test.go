package agentkit_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/schema"
)

func TestPromptWithMultimodalParts(t *testing.T) {
	dir := t.TempDir()
	// minimal valid 1x1 PNG signature bytes recognized by http.DetectContentType
	pngBytes := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 0, 0, 0, 13, 'I', 'H', 'D', 'R'}
	imgPath := filepath.Join(dir, "chart.png")
	pdfPath := filepath.Join(dir, "report.pdf")
	audioPath := filepath.Join(dir, "clip.wav")
	if err := os.WriteFile(imgPath, pngBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pdfPath, []byte("%PDF-1.4\n%%EOF"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(audioPath, []byte("RIFF....WAVE"), 0o600); err != nil {
		t.Fatal(err)
	}

	m := fake.Script(fake.Reply("Reviewed all attachments."))
	a, err := agentkit.New(m)
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.ChatWith(context.Background(), "t-mm", "Compare these",
		agentkit.ImageFile(imgPath),
		agentkit.PDFFile(pdfPath),
		agentkit.ImageURL("https://example.com/a.png"),
		agentkit.AudioFile(audioPath),
	)
	if err != nil {
		t.Fatal(err)
	}
	if res.Text() != "Reviewed all attachments." {
		t.Fatalf("text = %q", res.Text())
	}
	reqs := m.Requests()
	if len(reqs) != 1 || len(reqs[0].Messages) != 1 {
		t.Fatalf("reqs = %+v", reqs)
	}
	got := reqs[0].Messages[0].Content
	if len(got) != 5 ||
		got[0].Type != schema.BlockText ||
		got[1].Type != schema.BlockImage || got[1].MediaType != "image/png" ||
		got[2].Type != schema.BlockDocument || got[2].MediaType != "application/pdf" || got[2].Name != "report.pdf" ||
		got[3].Type != schema.BlockImage || got[3].URL != "https://example.com/a.png" ||
		got[4].Type != schema.BlockAudio || got[4].MediaType != "audio/wav" {
		t.Fatalf("unexpected content blocks: %+v", got)
	}

	// invalid files surface clean errors
	if _, err := agentkit.PromptWith("hi", agentkit.PDFFile(imgPath)); err == nil {
		t.Fatal("expected error for non-PDF")
	}
	if _, err := agentkit.PromptWith("hi", agentkit.ImageFile(pdfPath)); err == nil {
		t.Fatal("expected error for non-image")
	}
	if _, err := agentkit.PromptWith(""); err == nil {
		t.Fatal("expected error for empty prompt")
	}
}
