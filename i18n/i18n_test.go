package i18n

import (
	"errors"
	"io"
	"testing"
)

func TestCatalogAndErrors(t *testing.T) {
	zh := Catalog{"at most %d rules": "最多 %d 条规则", "bad pattern: %w": "正则无法编译：%w"}
	err := Errorf("at most %d rules", 3)
	if err.Error() != "at most 3 rules" {
		t.Fatalf("english: %s", err)
	}
	SetDefault(zh)
	defer SetDefault(nil)
	if err.Error() != "最多 3 条规则" || Sprintf("at most %d rules", 2) != "最多 2 条规则" || T("unknown") != "unknown" {
		t.Fatalf("zh: %s", err)
	}
	if e := err.(*Error); e.English() != "at most 3 rules" || e.In(nil) != "at most 3 rules" {
		t.Fatal("explicit language")
	}
	w := Errorf("bad pattern: %w", io.EOF)
	if !errors.Is(w, io.EOF) || w.Error() != "正则无法编译：EOF" {
		t.Fatalf("wrap: %v", w)
	}
	if Localize(w, nil) != "bad pattern: EOF" || Localize(io.EOF, zh) != "EOF" {
		t.Fatal("localize")
	}
}
