package skills

import (
	"strings"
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

func TestLoadSkillFSRootedSkill(t *testing.T) {
	fsys := fstest.MapFS{
		"SKILL.md": {Data: []byte("---\nname: rooted\ndescription: one skill\n---\nbody")},
		"res.txt":  {Data: []byte("resource")},
	}
	cat := LoadSkillFS("rooted", fsys)
	sk, ok := cat.Get("rooted")
	if !ok {
		t.Fatalf("missing rooted skill: %+v", cat)
	}
	text, err := body(sk)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(text, "res.txt\n") || strings.Contains(text, "./res.txt") {
		t.Fatalf("body listing %q", text)
	}
	res, err := resource(sk, "res.txt")
	if err != nil || res != "resource" {
		t.Fatalf("resource %q %v", res, err)
	}
}
