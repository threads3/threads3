package agentkit

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/threads3/threads3/schema"
)

// MaxMediaBytes bounds files loaded by ImageFile, PDFFile, AudioFile and
// VideoFile (20 MiB).
const MaxMediaBytes = 20 << 20

// Part is one content attachment for PromptWith / ChatWith. Errors from
// file-loading helpers (ImageFile, PDFFile, ...) are deferred until
// PromptWith / ChatWith assembles the message.
type Part struct {
	block schema.Block
	err   error
}

// TextPart adds an extra text block to a multimodal prompt.
func TextPart(text string) Part {
	return Part{block: schema.Block{Type: schema.BlockText, Text: text}}
}

// ImageBytes attaches an inline image; mediaType is sniffed when empty.
func ImageBytes(mediaType string, data []byte) Part {
	if len(data) == 0 {
		return Part{err: errors.New("agentkit: empty image data")}
	}
	if mediaType == "" {
		mediaType = http.DetectContentType(data)
	}
	return Part{block: schema.Block{Type: schema.BlockImage, MediaType: mediaType, Data: bytes.Clone(data)}}
}

// ImageURL attaches a remote image by URL.
func ImageURL(url string) Part {
	if strings.TrimSpace(url) == "" {
		return Part{err: errors.New("agentkit: empty image URL")}
	}
	return Part{block: schema.Block{Type: schema.BlockImage, URL: url}}
}

// ImageFile reads an image file (PNG, JPEG, GIF or WebP, ≤ MaxMediaBytes).
func ImageFile(path string) Part {
	data, err := readMediaFile(path)
	if err != nil {
		return Part{err: err}
	}
	mt := http.DetectContentType(data)
	switch mt {
	case "image/png", "image/jpeg", "image/gif", "image/webp":
	default:
		return Part{err: fmt.Errorf("agentkit: %s is not a supported image (detected %s)", path, mt)}
	}
	return Part{block: schema.Block{Type: schema.BlockImage, MediaType: mt, Data: data, Name: filepath.Base(path)}}
}

// PDFBytes attaches an inline PDF document.
func PDFBytes(name string, data []byte) Part {
	if len(data) == 0 {
		return Part{err: errors.New("agentkit: empty PDF data")}
	}
	if name == "" {
		name = "document.pdf"
	}
	return Part{block: schema.Block{Type: schema.BlockDocument, MediaType: "application/pdf", Data: bytes.Clone(data), Name: name}}
}

// PDFFile reads a PDF file (≤ MaxMediaBytes).
func PDFFile(path string) Part {
	data, err := readMediaFile(path)
	if err != nil {
		return Part{err: err}
	}
	if !bytes.HasPrefix(data, []byte("%PDF-")) {
		return Part{err: fmt.Errorf("agentkit: %s is not a PDF file", path)}
	}
	return Part{block: schema.Block{Type: schema.BlockDocument, MediaType: "application/pdf", Data: data, Name: filepath.Base(path)}}
}

var audioExtMIME = map[string]string{
	".wav":  "audio/wav",
	".mp3":  "audio/mpeg",
	".ogg":  "audio/ogg",
	".flac": "audio/flac",
	".m4a":  "audio/mp4",
}

// AudioFile reads an audio file (wav/mp3/ogg/flac/m4a, ≤ MaxMediaBytes).
func AudioFile(path string) Part {
	mt := audioExtMIME[strings.ToLower(filepath.Ext(path))]
	if mt == "" {
		return Part{err: fmt.Errorf("agentkit: unsupported audio extension for %s", path)}
	}
	data, err := readMediaFile(path)
	if err != nil {
		return Part{err: err}
	}
	return Part{block: schema.Block{Type: schema.BlockAudio, MediaType: mt, Data: data, Name: filepath.Base(path)}}
}

var videoExtMIME = map[string]string{
	".mp4":  "video/mp4",
	".webm": "video/webm",
}

// VideoFile reads a video file (mp4/webm, ≤ MaxMediaBytes).
func VideoFile(path string) Part {
	mt := videoExtMIME[strings.ToLower(filepath.Ext(path))]
	if mt == "" {
		return Part{err: fmt.Errorf("agentkit: unsupported video extension for %s", path)}
	}
	data, err := readMediaFile(path)
	if err != nil {
		return Part{err: err}
	}
	return Part{block: schema.Block{Type: schema.BlockVideo, MediaType: mt, Data: data, Name: filepath.Base(path)}}
}

func readMediaFile(path string) ([]byte, error) {
	fi, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("agentkit: stat %s: %w", path, err)
	}
	if fi.Size() > MaxMediaBytes {
		return nil, fmt.Errorf("agentkit: %s exceeds %d bytes", path, MaxMediaBytes)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("agentkit: read %s: %w", path, err)
	}
	return data, nil
}

// PromptWith builds a multimodal user input combining optional text and
// media attachments (ImageFile, PDFFile, ImageURL, AudioFile, VideoFile):
//
//	in, err := agentkit.PromptWith("Summarize this report", agentkit.PDFFile("q3.pdf"))
func PromptWith(text string, parts ...Part) (Input, error) {
	blocks := make([]schema.Block, 0, len(parts)+1)
	if text != "" {
		blocks = append(blocks, schema.Block{Type: schema.BlockText, Text: text})
	}
	for _, p := range parts {
		if p.err != nil {
			return nil, p.err
		}
		blocks = append(blocks, p.block)
	}
	if len(blocks) == 0 {
		return nil, errors.New("agentkit: empty prompt")
	}
	return UserMessages(schema.Message{Role: schema.RoleUser, Content: blocks}), nil
}

// ChatWith sends a multimodal prompt on thread ("" = a new thread).
func (a *Agent) ChatWith(ctx context.Context, thread, text string, parts ...Part) (*Result, error) {
	in, err := PromptWith(text, parts...)
	if err != nil {
		return nil, err
	}
	return a.Invoke(ctx, thread, in)
}
