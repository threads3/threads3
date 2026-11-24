package pdf

import (
	"bytes"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"io"
	"regexp"
	"sort"
	"strings"

	lpdf "github.com/ledongthuc/pdf"
)

// Image is one image object extracted from a PDF page.
type Image struct {
	Name string
	Page int
	Data []byte
}

// ExtractImages returns a PDF's image objects with their 1-based page number:
// JPEG streams as-is, and 8-bit DeviceRGB / DeviceGray Flate images re-encoded
// as PNG. Images smaller than minSide on both axes are skipped; at most
// maxImages are returned (0 = no cap).
func ExtractImages(data []byte, maxImages, minSide int) (out []Image) {
	defer func() {
		if recover() != nil {
			// a malformed file keeps what was found so far
		}
	}()
	r, err := lpdf.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil
	}
	jpegs := jpegStreams(data, maxImages)
	used := make([]bool, len(jpegs))
	for p := 1; p <= r.NumPage() && (maxImages <= 0 || len(out) < maxImages); p++ {
		page := r.Page(p)
		if page.V.IsNull() {
			continue
		}
		xo := page.V.Key("Resources").Key("XObject")
		names := xo.Keys()
		sort.Strings(names)
		for _, n := range names {
			v := xo.Key(n)
			if v.Key("Subtype").Name() != "Image" || (maxImages > 0 && len(out) >= maxImages) {
				continue
			}
			w, h := int(v.Key("Width").Int64()), int(v.Key("Height").Int64())
			if minSide > 0 && w < minSide && h < minSide {
				continue
			}
			img := Image{Name: fmt.Sprintf("page%d-%s", p, strings.TrimPrefix(n, "/")), Page: p}
			switch filterName(v) {
			case "DCTDecode":
				// the library cannot hand out raw JPEG bytes: match the stream by size
				for i, j := range jpegs {
					if !used[i] && j.w == w && j.h == h {
						used[i], img.Data = true, j.data
						img.Name += ".jpg"
						break
					}
				}
			case "FlateDecode", "":
				img.Data = flateImagePNG(v, w, h)
				img.Name += ".png"
			}
			if len(img.Data) > 0 {
				out = append(out, img)
			}
		}
	}
	return out
}

func filterName(v lpdf.Value) string {
	f := v.Key("Filter")
	switch f.Kind() {
	case lpdf.Name:
		return f.Name()
	case lpdf.Array:
		if f.Len() == 1 {
			return f.Index(0).Name()
		}
		return "multi"
	}
	return ""
}

// flateImagePNG decodes an 8-bit DeviceRGB / DeviceGray image to PNG (nil on anything else).
func flateImagePNG(v lpdf.Value, w, h int) (out []byte) {
	defer func() {
		if recover() != nil {
			out = nil
		}
	}()
	if v.Key("BitsPerComponent").Int64() != 8 || v.Key("DecodeParms").Kind() != lpdf.Null || w <= 0 || h <= 0 || w*h > 25_000_000 {
		return nil
	}
	comps := 0
	switch v.Key("ColorSpace").Name() {
	case "DeviceRGB":
		comps = 3
	case "DeviceGray":
		comps = 1
	default:
		return nil
	}
	rc := v.Reader()
	defer rc.Close()
	raw, err := io.ReadAll(io.LimitReader(rc, int64(w*h*comps)+1))
	if err != nil || len(raw) < w*h*comps {
		return nil
	}
	var img image.Image
	if comps == 1 {
		g := image.NewGray(image.Rect(0, 0, w, h))
		copy(g.Pix, raw)
		img = g
	} else {
		rgba := image.NewRGBA(image.Rect(0, 0, w, h))
		for i := 0; i < w*h; i++ {
			rgba.Set(i%w, i/w, color.RGBA{raw[3*i], raw[3*i+1], raw[3*i+2], 255})
		}
		img = rgba
	}
	var b bytes.Buffer
	if png.Encode(&b, img) != nil {
		return nil
	}
	return b.Bytes()
}

type jpegBlob struct {
	w, h int
	data []byte
}

var reDCTStream = regexp.MustCompile(`/DCTDecode[^>]*?>>\s*stream\r?\n`)

// jpegStreams finds the JPEG (DCTDecode) streams in a PDF's bytes.
func jpegStreams(data []byte, maxImages int) []jpegBlob {
	limit := -1
	if maxImages > 0 {
		limit = maxImages * 4
	}
	var out []jpegBlob
	for _, loc := range reDCTStream.FindAllIndex(data, limit) {
		start := loc[1]
		end := bytes.Index(data[start:], []byte("endstream"))
		if end < 0 {
			continue
		}
		blob := bytes.TrimRight(data[start:start+end], "\r\n")
		if len(blob) < 4 || blob[0] != 0xFF || blob[1] != 0xD8 {
			continue
		}
		cfg, err := jpeg.DecodeConfig(bytes.NewReader(blob))
		if err != nil {
			continue
		}
		out = append(out, jpegBlob{cfg.Width, cfg.Height, blob})
	}
	return out
}
