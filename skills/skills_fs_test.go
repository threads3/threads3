package skills

import (
	"testing"
	"testing/fstest"
)

func TestLoadFSAndMerge(t *testing.T) {
	fsys := fstest.MapFS{
		"review/SKILL.md":      {Data: []byte("---\nname: review\ndescription: from store\n---\nbody")},
		"review/ref/check.md":  {Data: []byte("checklist")},
		"notaskill/readme.txt": {Data: []byte("x")},
	}
	c := LoadFS(fsys)
	if len(c.Skills) != 1 || c.Skills[0].FS == nil || c.Skills[0].Description != "from store" {
		t.Fatalf("%+v", c.Skills)
	}
	if b, err := c.Skills[0].Body(); err != nil || b == "" {
		t.Fatalf("body %q %v", b, err)
	}
	dup := LoadFS(fstest.MapFS{"review/SKILL.md": {Data: []byte("---\nname: review\n---\nother")}})
	m := Merge(c, dup)
	if len(m.Skills) != 1 || m.Skills[0].Description != "from store" || len(m.Warnings) != 1 {
		t.Fatalf("merge %+v %v", m.Skills, m.Warnings)
	}
}
