package rag

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"iter"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"

	"github.com/threads3/threads3/kv"
	xrag "github.com/threads3/threads3/x/rag"
)

// ComponentLoader adapts the package's file loaders to the x/rag Loader
// component interface. It supports local and in-memory sources whose name or
// URI carries a known extension.
type ComponentLoader struct{}

// Load implements x/rag.Loader.
func (ComponentLoader) Load(ctx context.Context, src xrag.Source) iter.Seq2[xrag.Document, error] {
	return func(yield func(xrag.Document, error) bool) {
		name := src.Name
		if name == "" {
			name = src.URI
		}
		ld, ok := Loaders[strings.ToLower(filepath.Ext(name))]
		if !ok {
			yield(xrag.Document{}, ErrUnsupported)
			return
		}
		if src.Open == nil {
			yield(xrag.Document{}, ErrUnsupported)
			return
		}
		r, err := src.Open(ctx)
		if err != nil {
			yield(xrag.Document{}, err)
			return
		}
		data, err := io.ReadAll(io.LimitReader(r, MaxFileSize+1))
		cerr := r.Close()
		if err == nil {
			err = cerr
		}
		if err != nil {
			yield(xrag.Document{}, err)
			return
		}
		if int64(len(data)) > MaxFileSize {
			yield(xrag.Document{}, errTooLarge(name))
			return
		}
		loadName := src.URI
		if loadName == "" {
			loadName = name
		}
		parseName := loadName
		if strings.EqualFold(filepath.Ext(name), ".jsonl") && !strings.HasSuffix(strings.ToLower(parseName), ".jsonl") {
			parseName = name
		}
		docs, err := ld(parseName, data)
		if err != nil {
			yield(xrag.Document{}, err)
			return
		}
		for i := range docs {
			if parseName != loadName {
				if docs[i].ID == parseName {
					docs[i].ID = loadName
				} else if strings.HasPrefix(docs[i].ID, parseName+"#") {
					docs[i].ID = loadName + strings.TrimPrefix(docs[i].ID, parseName)
				}
				if docs[i].Source == parseName {
					docs[i].Source = loadName
				}
			}
		}
		for _, d := range docs {
			if d.ID == "" {
				d.ID = src.URI
			}
			if d.Source == "" {
				d.Source = src.URI
			}
			out := ToComponent(d)
			for k, v := range src.Metadata {
				if _, ok := out.Metadata[k]; !ok {
					out.Metadata[k] = v
				}
			}
			if !yield(out, nil) {
				return
			}
		}
	}
}

func errTooLarge(name string) error {
	return fmt.Errorf("rag: %s is larger than %d bytes", name, MaxFileSize)
}

// ToComponent converts this package's document shape to x/rag.Document.
func ToComponent(d Document) xrag.Document {
	meta := map[string]any{}
	for k, v := range d.Metadata {
		meta[k] = v
	}
	if d.Source != "" {
		meta["source"] = d.Source
	}
	if d.Title != "" {
		meta["title"] = d.Title
	}
	return xrag.Document{ID: d.ID, Content: d.Text, Metadata: meta}
}

// FromComponent converts an x/rag.Document to this package's document shape.
func FromComponent(d xrag.Document) Document {
	out := Document{ID: d.ID, Text: d.Content, Metadata: map[string]any{}}
	for k, v := range d.Metadata {
		switch k {
		case "source":
			if s, ok := v.(string); ok {
				out.Source = s
				continue
			}
		case "title":
			if s, ok := v.(string); ok {
				out.Title = s
				continue
			}
		}
		out.Metadata[k] = v
	}
	if len(out.Metadata) == 0 {
		out.Metadata = nil
	}
	return out
}

// SplitTransformer is the recursive character splitter as an x/rag Transformer.
type SplitTransformer struct{ Splitter Splitter }

// Transform implements x/rag.Transformer.
func (t SplitTransformer) Transform(ctx context.Context, docs iter.Seq2[xrag.Document, error]) iter.Seq2[xrag.Document, error] {
	return func(yield func(xrag.Document, error) bool) {
		for d, err := range docs {
			if err != nil {
				if !yield(xrag.Document{}, err) {
					return
				}
				continue
			}
			for i, part := range t.Splitter.Split(d.Content) {
				out := d
				out.ID = d.ID + "#" + strconv.Itoa(i+1)
				out.Content = part
				out.Metadata = map[string]any{}
				for k, v := range d.Metadata {
					out.Metadata[k] = v
				}
				out.Metadata[xrag.MetaParentID] = d.ID
				if !yield(out, nil) {
					return
				}
			}
			select {
			case <-ctx.Done():
				yield(xrag.Document{}, ctx.Err())
				return
			default:
			}
		}
	}
}

// IndexRetriever adapts Index to x/rag.Retriever. Vector-only queries are not
// supported because kv stores own their embedding computation; text queries use
// the store embedding when configured.
type IndexRetriever struct {
	Index  *Index
	Hybrid bool
}

// Retrieve implements x/rag.Retriever.
func (r IndexRetriever) Retrieve(ctx context.Context, q xrag.Query) ([]xrag.Hit, error) {
	if r.Index == nil {
		return nil, ErrUnsupported
	}
	if len(q.Vector) != 0 {
		return nil, fmt.Errorf("rag: vector queries are owned by the kv store embedder")
	}
	k := q.TopK
	if k <= 0 {
		k = 5
	}
	out := make([]xrag.Hit, 0, k)
	appendHit := func(h Hit) bool {
		d := ToComponent(Document{ID: h.DocID, Text: h.Text, Source: h.Source, Title: h.Title, Metadata: h.Metadata})
		d.ID = chunkKey(h.Chunk)
		if !metadataMatch(d.Metadata, q.Filter) {
			return false
		}
		out = append(out, xrag.Hit{Document: d, Score: h.Score})
		return true
	}
	if len(q.Filter) == 0 || q.Hybrid || r.Hybrid {
		var hits []Hit
		var err error
		if q.Hybrid || r.Hybrid {
			hits, err = r.Index.SearchHybrid(ctx, q.Text, max(k*4, 2000), prefixedMetadataFilter(q.Filter))
		} else {
			hits, err = r.Index.Search(ctx, q.Text, k, nil)
		}
		if err != nil {
			return nil, err
		}
		for _, h := range hits {
			if appendHit(h) && len(out) >= k {
				break
			}
		}
		return out, nil
	}
	if err := r.Index.check(ctx); err != nil {
		return nil, err
	}
	for offset := 0; len(out) < k; offset += 200 {
		items, err := r.Index.Store.Search(ctx, kv.Query{Prefix: r.Index.ns(), Query: q.Text, Limit: 200, Offset: offset})
		if err != nil {
			return nil, err
		}
		for _, it := range items {
			var c Chunk
			if json.Unmarshal(it.Value, &c) != nil {
				continue
			}
			if appendHit(Hit{Chunk: c, Score: it.Score}) && len(out) >= k {
				break
			}
		}
		if len(items) < 200 {
			break
		}
	}
	return out, nil
}

var (
	_ xrag.Loader      = ComponentLoader{}
	_ xrag.Transformer = SplitTransformer{}
	_ xrag.Retriever   = IndexRetriever{}
)

func metadataMatch(meta, filter map[string]any) bool {
	for k, want := range filter {
		got, ok := meta[k]
		if !ok {
			return false
		}
		graw, gerr := json.Marshal(got)
		wraw, werr := json.Marshal(want)
		if gerr != nil || werr != nil || !reflect.DeepEqual(graw, wraw) {
			return false
		}
	}
	return true
}

func prefixedMetadataFilter(filter map[string]any) map[string]any {
	if len(filter) == 0 {
		return nil
	}
	out := make(map[string]any, len(filter))
	for k, v := range filter {
		out["metadata."+k] = v
	}
	return out
}
