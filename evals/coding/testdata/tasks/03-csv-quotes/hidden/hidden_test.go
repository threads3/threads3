package evaltask

import (
	"reflect"
	"testing"
)

func TestHiddenSplit(t *testing.T) {
	cases := []struct {
		in   string
		want []string
	}{
		{``, []string{""}},
		{`a,,b`, []string{"a", "", "b"}},
		{`"x,y",z`, []string{"x,y", "z"}},
		{`""""`, []string{`"`}},
		{`"a ""b"" c","d,e",f`, []string{`a "b" c`, "d,e", "f"}},
	}
	for _, c := range cases {
		if got := SplitLine(c.in); !reflect.DeepEqual(got, c.want) {
			t.Fatalf("SplitLine(%q) = %q, want %q", c.in, got, c.want)
		}
	}
	for _, f := range [][]string{{"a", "b"}, {`he said "no"`, "x,y", ""}, {`"`}} {
		if got := SplitLine(JoinLine(f)); !reflect.DeepEqual(got, f) {
			t.Fatalf("round trip %q -> %q", f, got)
		}
	}
}
