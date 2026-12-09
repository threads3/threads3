package coding

import (
	"encoding/json"
	"io/fs"
	"reflect"
	"strings"
	"testing"
)

func plan(t *testing.T, files map[string]string, patch string) ([]PatchChange, error) {
	t.Helper()
	ops, err := ParsePatch(patch)
	if err != nil {
		return nil, err
	}
	return PlanPatch(ops, func(p string) string { return p }, func(p string) ([]byte, error) {
		s, ok := files[p]
		if !ok {
			return nil, fs.ErrNotExist
		}
		return []byte(s), nil
	})
}

func TestApplyPatchMultiFile(t *testing.T) {
	files := map[string]string{
		"a.go":     "package a\n\nfunc A() int {\n\treturn 1\n}\n\nfunc B() int {\n\treturn 2\n}\n",
		"old.go":   "package a\n\nconst X = 1\n",
		"gone.txt": "bye\n",
	}
	got, err := plan(t, files, `*** Begin Patch
*** Update File: a.go
@@ func B() int {
-	return 2
+	return 3
*** Add File: docs/new.md
+# New
+
+text
*** Update File: old.go
*** Move to: renamed.go
@@
 package a
 
-const X = 1
+const X = 2
*** Delete File: gone.txt
*** End Patch`)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"a.go":        "package a\n\nfunc A() int {\n\treturn 1\n}\n\nfunc B() int {\n\treturn 3\n}\n",
		"docs/new.md": "# New\n\ntext\n",
		"renamed.go":  "package a\n\nconst X = 2\n",
	}
	var sums []string
	for _, c := range got {
		if c.Summary != "" {
			sums = append(sums, c.Summary)
		}
		if c.Delete {
			if c.Path != "old.go" && c.Path != "gone.txt" {
				t.Errorf("unexpected delete %s", c.Path)
			}
			continue
		}
		if string(c.Content) != want[c.Path] {
			t.Errorf("%s:\n%q\nwant\n%q", c.Path, c.Content, want[c.Path])
		}
	}
	if !reflect.DeepEqual(sums, []string{"M a.go", "A docs/new.md", "R old.go -> renamed.go", "D gone.txt"}) {
		t.Fatalf("summaries %v", sums)
	}
	if s := PatchResult(got); !strings.HasPrefix(s, "applied patch:\nM a.go") {
		t.Fatal(s)
	}
}

func TestApplyPatchMatching(t *testing.T) {
	src := "x\nfunc f() {\n    a := 1   \n    b := 2\n}\nfunc g() {\n    a := 1\n    b := 2\n}"
	cases := []struct {
		name, patch, want, err string
	}{
		{"context header picks the second occurrence", "@@ func g() {\n     a := 1\n-    b := 2\n+    b := 3", "x\nfunc f() {\n    a := 1   \n    b := 2\n}\nfunc g() {\n    a := 1\n    b := 3\n}", ""},
		{"trailing whitespace is forgiven", " func f() {\n-    a := 1\n+    a := 9\n", "x\nfunc f() {\n    a := 9\n    b := 2\n}\nfunc g() {\n    a := 1\n    b := 2\n}", ""},
		{"indentation is forgiven last", "-a := 1\n+    a := 0\n b := 2\n }\n func g() {", "x\nfunc f() {\n    a := 0\n    b := 2\n}\nfunc g() {\n    a := 1\n    b := 2\n}", ""},
		{"hunks apply in order", "@@\n-    b := 2\n+    B\n@@\n-    b := 2\n+    BB", "x\nfunc f() {\n    a := 1   \n    B\n}\nfunc g() {\n    a := 1\n    BB\n}", ""},
		{"end of file", "-}\n+} // g\n*** End of File", "x\nfunc f() {\n    a := 1   \n    b := 2\n}\nfunc g() {\n    a := 1\n    b := 2\n} // g", ""},
		{"insertion after header", "@@ x\n+y", "x\ny\nfunc f() {\n    a := 1   \n    b := 2\n}\nfunc g() {\n    a := 1\n    b := 2\n}", ""},
		{"missing lines", "-nope\n+yes", "", "hunk 1 did not apply"},
		{"missing header", "@@ func h() {\n-a\n+b", "", "@@ line \"func h() {\" was not found"},
	}
	t.Run("insertion keeps missing final newline", func(t *testing.T) {
		got, err := plan(t, map[string]string{"f.go": "x"}, "*** Begin Patch\n*** Update File: f.go\n@@ x\n+y\n*** End Patch")
		if err != nil || len(got) != 1 || string(got[0].Content) != "x\ny" {
			t.Fatalf("%v %q", err, got[0].Content)
		}
	})
	for _, c := range cases {
		got, err := plan(t, map[string]string{"f.go": src}, "*** Begin Patch\n*** Update File: f.go\n"+c.patch+"\n*** End Patch")
		if c.err != "" {
			if err == nil || !strings.Contains(err.Error(), c.err) {
				t.Errorf("%s: err %v, want %q", c.name, err, c.err)
			}
			continue
		}
		if err != nil || len(got) != 1 || string(got[0].Content) != c.want {
			t.Errorf("%s: %v\n%+v\nwant\n%q", c.name, err, got, c.want)
		}
	}
}

func TestApplyPatchCRLFAndBlankContext(t *testing.T) {
	got, err := plan(t, map[string]string{"w.txt": "one\r\n\r\ntwo\r\n"}, "*** Begin Patch\n*** Update File: w.txt\n one\n\n-two\n+2\n*** End Patch\n")
	if err != nil || string(got[0].Content) != "one\r\n\r\n2\r\n" {
		t.Fatalf("%v %+v", err, got)
	}
}

func TestApplyPatchPreservesMixedLineEndings(t *testing.T) {
	mixed := "one\ntwo\r\nthree\n"
	t.Run("update", func(t *testing.T) {
		got, err := plan(t, map[string]string{"m.txt": mixed}, "*** Begin Patch\n*** Update File: m.txt\n-two\n+2\n*** End Patch\n")
		if err != nil || string(got[0].Content) != "one\n2\r\nthree\n" {
			t.Fatalf("%v %q", err, got[0].Content)
		}
	})
	t.Run("delete final line", func(t *testing.T) {
		got, err := plan(t, map[string]string{"m.txt": mixed}, "*** Begin Patch\n*** Update File: m.txt\n-three\n*** End Patch\n")
		if err != nil || string(got[0].Content) != "one\ntwo\r\n" {
			t.Fatalf("%v %q", err, got[0].Content)
		}
	})
	t.Run("insertion uses majority line ending", func(t *testing.T) {
		got, err := plan(t, map[string]string{"m.txt": mixed}, "*** Begin Patch\n*** Update File: m.txt\n@@ one\n+inserted\n*** End Patch\n")
		if err != nil || string(got[0].Content) != "one\ninserted\ntwo\r\nthree\n" {
			t.Fatalf("%v %q", err, got[0].Content)
		}
	})
	t.Run("move without hunks", func(t *testing.T) {
		got, err := plan(t, map[string]string{"m.txt": mixed}, "*** Begin Patch\n*** Update File: m.txt\n*** Move to: moved.txt\n*** End Patch\n")
		if err != nil {
			t.Fatal(err)
		}
		for _, change := range got {
			if !change.Delete && string(change.Content) != mixed {
				t.Fatalf("move rewrote line endings: %q", change.Content)
			}
		}
	})
}

func TestApplyPatchMixedHunkLineEndings(t *testing.T) {
	t.Run("replacement after earlier deletion", func(t *testing.T) {
		src := "d\nctx\nr\r\ntail\n"
		got, err := plan(t, map[string]string{"m.txt": src}, "*** Begin Patch\n*** Update File: m.txt\n-d\n ctx\n-r\n+x\n*** End Patch\n")
		if err != nil || string(got[0].Content) != "ctx\nx\r\ntail\n" {
			t.Fatalf("%v %q", err, got[0].Content)
		}
	})
	t.Run("edit then delete unterminated final line", func(t *testing.T) {
		got, err := plan(t, map[string]string{"f.txt": "one\ntwo"}, "*** Begin Patch\n*** Update File: f.txt\n-one\n+1\n@@\n-two\n*** End Patch\n")
		if err != nil || string(got[0].Content) != "1" {
			t.Fatalf("%v %q", err, got[0].Content)
		}
	})
}

func TestApplyPatchFinalLineEdgeCases(t *testing.T) {
	t.Run("deleting final line does not drop exposed blank line", func(t *testing.T) {
		got, err := plan(t, map[string]string{"f.txt": "one\n\nlast"}, "*** Begin Patch\n*** Update File: f.txt\n-last\n*** End Patch\n")
		if err != nil || string(got[0].Content) != "one\n\n" {
			t.Fatalf("%v %q", err, got[0].Content)
		}
	})
	t.Run("addition first replacement keeps replaced line ending", func(t *testing.T) {
		got, err := plan(t, map[string]string{"f.txt": "first\nsecond\r\nthird\n"}, "*** Begin Patch\n*** Update File: f.txt\n+x\n-second\n*** End Patch\n")
		if err != nil || string(got[0].Content) != "first\nx\r\nthird\n" {
			t.Fatalf("%v %q", err, got[0].Content)
		}
	})
}

func TestApplyPatchErrors(t *testing.T) {
	files := map[string]string{"a.txt": "a\n", "b.txt": "b\n"}
	for _, c := range []struct{ patch, err string }{
		{"*** Update File: a.txt\n-a\n+b", "must start with"},
		{"*** Begin Patch\n*** End Patch", "changes no files"},
		{"*** Begin Patch\n*** Add File: a.txt\n+x", "already exists"},
		{"*** Begin Patch\n*** Add File: n.txt\nx", "starts with +"},
		{"*** Begin Patch\n*** Delete File: zz.txt", "delete zz.txt"},
		{"*** Begin Patch\n*** Update File: zz.txt\n-a\n+b", "update zz.txt"},
		{"*** Begin Patch\n*** Update File: a.txt\n-a\n+b\n*** Update File: a.txt\n-b\n+c", "more than once"},
		{"*** Begin Patch\n*** Update File: a.txt\n*** Move to: b.txt\n-a\n+c", "target already exists"},
		{"*** Begin Patch\n*** Update File: a.txt\n", "no hunks"},
		{"*** Begin Patch\n*** Update File: a.txt\n?a", "start with ' ', '-' or '+'"},
		{"*** Begin Patch\nhello", "unexpected line"},
	} {
		if _, err := plan(t, files, c.patch); err == nil || !strings.Contains(err.Error(), c.err) {
			t.Errorf("%q: err %v, want %q", c.patch, err, c.err)
		}
	}
	// a failing later hunk fails the whole patch: nothing is planned
	if got, err := plan(t, files, "*** Begin Patch\n*** Update File: a.txt\n-a\n+A\n*** Update File: b.txt\n-zzz\n+B\n*** End Patch"); err == nil || got != nil {
		t.Fatalf("partial plan %v %v", got, err)
	}
}

func TestPatchPaths(t *testing.T) {
	in, _ := json.Marshal(map[string]string{"patch": "*** Begin Patch\n*** Update File: a.go\n*** Move to: b.go\n-x\n+y\n*** Add File: c.go\n+z\n*** End Patch"})
	if got := PatchPaths(in); !reflect.DeepEqual(got, []string{"a.go", "b.go", "c.go"}) {
		t.Fatal(got)
	}
	if PatchPaths(json.RawMessage(`{"patch":"junk"}`)) != nil {
		t.Fatal("junk parsed")
	}
}
