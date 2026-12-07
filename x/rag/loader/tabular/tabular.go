// Package tabular loads CSV and XLSX files as portable rag documents.
package tabular

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/xml"
	"errors"
	"io"
	"iter"
	"path/filepath"
	"strconv"
	"strings"

	xrag "github.com/threads3/threads3/x/rag"
)

// Loader emits one document per CSV file or XLSX sheet.
type Loader struct{}

const maxTableSlots = 1 << 20

// Load implements xrag.Loader.
func (Loader) Load(ctx context.Context, src xrag.Source) iter.Seq2[xrag.Document, error] {
	return func(yield func(xrag.Document, error) bool) {
		if src.Open == nil {
			yield(xrag.Document{}, errors.New("tabular: source has no Open"))
			return
		}
		r, err := src.Open(ctx)
		if err != nil {
			yield(xrag.Document{}, err)
			return
		}
		defer r.Close()
		data, err := io.ReadAll(io.LimitReader(r, 64<<20))
		if err != nil {
			yield(xrag.Document{}, err)
			return
		}
		name := strings.ToLower(src.Name)
		if name == "" {
			name = strings.ToLower(src.URI)
		}
		var docs []xrag.Document
		if strings.HasSuffix(name, ".xlsx") {
			docs, err = xlsxDocs(src.URI, data)
		} else {
			docs, err = csvDocs(src.URI, data)
		}
		if err != nil {
			yield(xrag.Document{}, err)
			return
		}
		for _, d := range docs {
			for k, v := range src.Metadata {
				if d.Metadata[k] == nil {
					d.Metadata[k] = v
				}
			}
			if !yield(d, nil) {
				return
			}
		}
	}
}

func csvDocs(uri string, data []byte) ([]xrag.Document, error) {
	rows, err := csv.NewReader(bytes.NewReader(data)).ReadAll()
	if err != nil {
		return nil, err
	}
	return []xrag.Document{{ID: uri, Content: rowsMarkdown(rows), Metadata: map[string]any{"format": "csv"}}}, nil
}

func rowsMarkdown(rows [][]string) string {
	var b strings.Builder
	for _, row := range rows {
		b.WriteString("| ")
		for i, c := range row {
			if i > 0 {
				b.WriteString(" | ")
			}
			b.WriteString(strings.ReplaceAll(c, "|", "\\|"))
		}
		b.WriteString(" |\n")
	}
	return b.String()
}

func xlsxDocs(uri string, data []byte) ([]xrag.Document, error) {
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, err
	}
	shared, err := sharedStrings(zr)
	if err != nil {
		return nil, err
	}
	var docs []xrag.Document
	sheet := 0
	for _, f := range zr.File {
		if !strings.HasPrefix(f.Name, "xl/worksheets/sheet") || !strings.HasSuffix(f.Name, ".xml") {
			continue
		}
		sheet++
		rc, err := f.Open()
		if err != nil {
			return nil, err
		}
		raw, err := readAllLimited(rc, 32<<20)
		rc.Close()
		if err != nil {
			return nil, err
		}
		rows, err := sheetRows(raw, shared)
		if err != nil {
			return nil, err
		}
		docs = append(docs, xrag.Document{ID: uri + "#" + strconv.Itoa(sheet), Content: rowsMarkdown(rows), Metadata: map[string]any{"format": "xlsx", "sheet": sheet, "sheet_name": filepath.Base(strings.TrimSuffix(f.Name, ".xml"))}})
	}
	if len(docs) == 0 {
		return nil, errors.New("tabular: xlsx contains no worksheets")
	}
	return docs, nil
}

func readAllLimited(r io.Reader, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, errors.New("tabular: decompressed xlsx part too large")
	}
	return data, nil
}

func sharedStrings(zr *zip.Reader) ([]string, error) {
	for _, f := range zr.File {
		if f.Name != "xl/sharedStrings.xml" {
			continue
		}
		rc, err := f.Open()
		if err != nil {
			return nil, err
		}
		defer rc.Close()
		raw, err := readAllLimited(rc, 64<<20)
		if err != nil {
			return nil, err
		}
		var v struct {
			Items []struct {
				Text string `xml:"t"`
				Rich []struct {
					Text string `xml:"t"`
				} `xml:"r"`
			} `xml:"si"`
		}
		if xml.Unmarshal(raw, &v) != nil {
			return nil, errors.New("tabular: invalid shared strings")
		}
		out := make([]string, 0, len(v.Items))
		for _, si := range v.Items {
			if si.Text != "" {
				out = append(out, si.Text)
			} else {
				var s strings.Builder
				for _, r := range si.Rich {
					s.WriteString(r.Text)
				}
				out = append(out, s.String())
			}
		}
		return out, nil
	}
	return nil, nil
}

func cellColumn(ref string) int {
	col := 0
	seen := false
	for _, c := range []byte(ref) {
		if c < 'A' || c > 'Z' {
			break
		}
		seen = true
		col = col*26 + int(c-'A'+1)
	}
	if !seen || col == 0 {
		return -1
	}
	return col - 1
}

func sheetRows(raw []byte, shared []string) ([][]string, error) {
	var sheet struct {
		Rows []struct {
			Cells []struct {
				Ref    string `xml:"r,attr"`
				Type   string `xml:"t,attr"`
				V      string `xml:"v"`
				Inline struct {
					Text string `xml:"t"`
				} `xml:"is"`
			} `xml:"c"`
		} `xml:"sheetData>row"`
	}
	if err := xml.Unmarshal(raw, &sheet); err != nil {
		return nil, err
	}
	rows := make([][]string, 0, len(sheet.Rows))
	slots := 0
	for _, r := range sheet.Rows {
		row := make([]string, 0, len(r.Cells))
		for _, c := range r.Cells {
			v := c.V
			if c.Type == "s" {
				if n, err := strconv.Atoi(v); err == nil && n >= 0 && n < len(shared) {
					v = shared[n]
				}
			} else if c.Type == "inlineStr" {
				v = c.Inline.Text
			}
			col := len(row)
			if n := cellColumn(c.Ref); n >= 0 {
				col = n
			}
			if col >= len(row) {
				slots += col + 1 - len(row)
				if slots > maxTableSlots {
					return nil, errors.New("tabular: xlsx table too wide")
				}
				for len(row) <= col {
					row = append(row, "")
				}
			}
			row[col] = v
		}
		rows = append(rows, row)
	}
	return rows, nil
}

var _ xrag.Loader = Loader{}
