package tabular

import (
	"archive/zip"
	"bytes"
	"context"
	"io"
	"strings"
	"testing"

	xrag "github.com/threads3/threads3/x/rag"
)

func openBytes(data []byte) func(context.Context) (io.ReadCloser, error) {
	return func(context.Context) (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(data)), nil }
}

func TestCSV(t *testing.T) {
	docs, err := xrag.Seq(context.Background(), Loader{}.Load(context.Background(), xrag.Source{URI: "x.csv", Name: "x.csv", Open: openBytes([]byte("a,b\n1,2\n"))}))
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 1 || !strings.Contains(docs[0].Content, "| a | b |") {
		t.Fatalf("%+v", docs)
	}
}

func TestXLSX(t *testing.T) {
	var b bytes.Buffer
	zw := zip.NewWriter(&b)
	f, _ := zw.Create("xl/worksheets/sheet1.xml")
	_, _ = f.Write([]byte(`<worksheet><sheetData><row><c r="A1" t="s"><v>0</v></c><c r="C1"><v>b</v></c></row></sheetData></worksheet>`))
	f, _ = zw.Create("xl/sharedStrings.xml")
	_, _ = f.Write([]byte(`<sst><si><t>a</t></si></sst>`))
	_ = zw.Close()
	docs, err := xrag.Seq(context.Background(), Loader{}.Load(context.Background(), xrag.Source{URI: "x.xlsx", Name: "x.xlsx", Open: openBytes(b.Bytes())}))
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 1 || !strings.Contains(docs[0].Content, "| a |  | b |") {
		t.Fatalf("%+v", docs)
	}
}
