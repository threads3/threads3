package evaltask

import (
	"reflect"
	"testing"
)

func TestSplitSimple(t *testing.T) {
	got := SplitLine(`a,b,c`)
	if !reflect.DeepEqual(got, []string{"a", "b", "c"}) {
		t.Fatalf("got %q", got)
	}
}

func TestSplitEscapedQuote(t *testing.T) {
	got := SplitLine(`"say ""hi""",x`)
	want := []string{`say "hi"`, "x"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}
