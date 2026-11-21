package rag

import (
	"archive/zip"
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
)

// MaxDocxXML caps the uncompressed size of word/document.xml.
const MaxDocxXML = 50 << 20

// Errors of ExtractDOCX.
var (
	ErrNotDOCX    = errors.New("not a valid .docx file")
	ErrDOCXTooBig = fmt.Errorf("document.xml exceeds %d MiB", MaxDocxXML>>20)
	ErrNoText     = errors.New("the document has no extractable text")
)

func init() { Loaders[".docx"] = LoadDOCX }

// LoadDOCX loads a Word document (headings become Markdown "#" lines,
// table rows "a | b").
func LoadDOCX(path string, data []byte) ([]Document, error) {
	text, err := ExtractDOCX(data)
	if err != nil {
		return nil, fmt.Errorf("rag: %s: %w", path, err)
	}
	return []Document{{ID: path, Source: path, Text: text}}, nil
}

// ExtractDOCX returns the text of a .docx file (stdlib zip + xml).
func ExtractDOCX(data []byte) (string, error) {
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return "", ErrNotDOCX
	}
	var f *zip.File
	for _, x := range zr.File {
		if x.Name == "word/document.xml" {
			f = x
		}
	}
	if f == nil {
		return "", fmt.Errorf("%w (word/document.xml missing)", ErrNotDOCX)
	}
	rc, err := f.Open()
	if err != nil {
		return "", ErrNotDOCX
	}
	defer rc.Close()
	lr := &io.LimitedReader{R: rc, N: MaxDocxXML + 1}
	dec := xml.NewDecoder(lr)
	var out, para, cell strings.Builder
	var heading int
	var rowCells []string
	inTable, inText := 0, false
	flushPara := func() {
		t := strings.TrimSpace(para.String())
		if inTable > 0 {
			if t != "" {
				if cell.Len() > 0 {
					cell.WriteString(" ")
				}
				cell.WriteString(t)
			}
		} else if t != "" {
			if heading > 0 {
				t = strings.Repeat("#", heading) + " " + t
			}
			out.WriteString(t + "\n")
		}
		para.Reset()
		heading = 0
	}
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			if lr.N <= 0 {
				return "", ErrDOCXTooBig
			}
			return "", fmt.Errorf("%w: could not read its content", ErrNotDOCX)
		}
		switch t := tok.(type) {
		case xml.StartElement:
			switch t.Name.Local {
			case "tbl":
				inTable++
			case "tc":
				cell.Reset()
			case "pStyle":
				for _, a := range t.Attr {
					if a.Name.Local == "val" {
						heading = headingLevel(a.Value)
					}
				}
			case "t":
				inText = true
			case "tab":
				para.WriteString("\t")
			case "br", "cr":
				para.WriteString("\n")
			}
		case xml.EndElement:
			switch t.Name.Local {
			case "t":
				inText = false
			case "p":
				flushPara()
			case "tc":
				rowCells = append(rowCells, strings.TrimSpace(cell.String()))
				cell.Reset()
			case "tr":
				if len(rowCells) > 0 {
					out.WriteString(strings.Join(rowCells, " | ") + "\n")
				}
				rowCells = nil
			case "tbl":
				inTable--
				out.WriteString("\n")
			}
		case xml.CharData:
			if inText {
				para.Write(t)
			}
		}
	}
	text := strings.TrimSpace(out.String())
	if text == "" {
		return "", ErrNoText
	}
	return text, nil
}

var reHeading = regexp.MustCompile(`(?i)^(?:heading|标题)\s*([1-6])$`)

func headingLevel(style string) int {
	if m := reHeading.FindStringSubmatch(strings.TrimSpace(style)); m != nil {
		return int(m[1][0] - '0')
	}
	return 0
}
