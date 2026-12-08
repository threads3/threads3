// Package apicheck pins the exported API of the public packages to the
// golden files in api/ (one line per exported name, signatures without
// parameter names), so an API change is visible in review and deliberate:
//
//	THREADS3_UPDATE_API=1 go test ./internal/apicheck
//
// rewrites them. Removed or changed lines are breaking changes: note them
// under Changed / Removed in CHANGELOG.md and in docs/migration.md.
package apicheck

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// public lists the packages whose APIs are pinned, including packages
// outside the planned 1.0 stability scope documented in docs/stability.md.
var public = []string{
	"kv", "kv/kvtest", "kv/storekv",
	"assets", "assets/agentmw",
	"agent", "agent/contextplan", "agent/mwtest", "team", "evals", "improve",
	"deep", "deep/host", "deep/interpreter", "ext",
	"rag", "mcp", "mcp/mcpserver",
	"tool", "model", "model/catalog", "model/modeltest", "model/router", "schema", "store",
	"security", "vault", "netguard",
	"backend", "backend/backendtest",
	"log", "log/logtest", "durable", "durable/durabletest", "flow", "session", "session/sessiontest",
	"integrations/model/provider", "integrations/model/fake", "integrations/otel",
	"x/serve",
	"x/rag", "x/rag/loadertest", "x/rag/embeddertest", "x/rag/retrievertest",
	"x/tracing", "x/tracing/otel", "x/tracing/langfuse", "x/tracing/langsmith", "x/tracing/openinference", "x/tracing/cozeloop",
	"x/code", "x/code/tui",
}

func TestAPI(t *testing.T) {
	update := os.Getenv("THREADS3_UPDATE_API") != ""
	for _, pkg := range public {
		got := strings.Join(api(t, filepath.Join("..", "..", pkg)), "\n") + "\n"
		golden := filepath.Join("..", "..", "api", strings.ReplaceAll(pkg, "/", "_")+".txt")
		if update {
			if err := os.MkdirAll(filepath.Dir(golden), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(golden, []byte(got), 0o644); err != nil {
				t.Fatal(err)
			}
			continue
		}
		want, err := os.ReadFile(golden)
		if err != nil {
			t.Errorf("%s: no golden API file (THREADS3_UPDATE_API=1 go test ./internal/apicheck): %v", pkg, err)
			continue
		}
		if string(want) == got {
			continue
		}
		added, removed := diff(strings.Split(strings.TrimSpace(string(want)), "\n"), strings.Split(strings.TrimSpace(got), "\n"))
		t.Errorf("%s: the exported API changed.\nremoved or changed (breaking: note them in CHANGELOG.md and docs/migration.md):\n  %s\nadded:\n  %s\naccept with THREADS3_UPDATE_API=1 go test ./internal/apicheck",
			pkg, strings.Join(removed, "\n  "), strings.Join(added, "\n  "))
	}
}

func diff(old, cur []string) (added, removed []string) {
	for _, l := range cur {
		if !slices.Contains(old, l) {
			added = append(added, l)
		}
	}
	for _, l := range old {
		if !slices.Contains(cur, l) {
			removed = append(removed, l)
		}
	}
	return added, removed
}

// api lists the exported declarations of the package in dir, sorted.
func api(t *testing.T, dir string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no Go files in %s", dir)
	}
	fset := token.NewFileSet()
	var out []string
	expr := func(e ast.Expr) string {
		var b bytes.Buffer
		_ = printer.Fprint(&b, fset, stripNames(e))
		return strings.Join(strings.Fields(b.String()), " ")
	}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		af, err := parser.ParseFile(fset, f, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		if c := buildConstraint(af); c != "" && !strings.Contains(c, "!") {
			continue // e.g. the threads3_nosqlite variant: the default build is the API
		}
		for _, d := range af.Decls {
			switch d := d.(type) {
			case *ast.FuncDecl:
				if !d.Name.IsExported() {
					continue
				}
				if d.Recv == nil {
					out = append(out, "func "+d.Name.Name+strings.TrimPrefix(expr(d.Type), "func"))
					continue
				}
				recv := d.Recv.List[0].Type
				if base := recvBase(recv); base == "" || !ast.IsExported(base) {
					continue
				}
				out = append(out, "method ("+expr(recv)+") "+d.Name.Name+strings.TrimPrefix(expr(d.Type), "func"))
			case *ast.GenDecl:
				for _, s := range d.Specs {
					switch s := s.(type) {
					case *ast.TypeSpec:
						if !s.Name.IsExported() {
							continue
						}
						tp := typeParams(s.TypeParams, expr)
						switch ty := s.Type.(type) {
						case *ast.StructType:
							out = append(out, "type "+s.Name.Name+tp+" struct")
							for _, fl := range ty.Fields.List {
								if len(fl.Names) == 0 {
									out = append(out, "embed "+s.Name.Name+" "+expr(fl.Type))
								}
								for _, n := range fl.Names {
									if n.IsExported() {
										out = append(out, "field "+s.Name.Name+"."+n.Name+" "+expr(fl.Type))
									}
								}
							}
						case *ast.InterfaceType:
							out = append(out, "type "+s.Name.Name+tp+" interface")
							for _, m := range ty.Methods.List {
								if len(m.Names) == 0 {
									out = append(out, "embed "+s.Name.Name+" "+expr(m.Type))
								}
								for _, n := range m.Names {
									out = append(out, "method "+s.Name.Name+"."+n.Name+strings.TrimPrefix(expr(m.Type), "func"))
								}
							}
						default:
							eq := " "
							if s.Assign.IsValid() {
								eq = " = "
							}
							out = append(out, "type "+s.Name.Name+tp+eq+expr(s.Type))
						}
					case *ast.ValueSpec:
						for _, n := range s.Names {
							if !n.IsExported() {
								continue
							}
							line := d.Tok.String() + " " + n.Name
							if s.Type != nil {
								line += " " + expr(s.Type)
							}
							out = append(out, line)
						}
					}
				}
			}
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func buildConstraint(f *ast.File) string {
	for _, cg := range f.Comments {
		for _, c := range cg.List {
			if strings.HasPrefix(c.Text, "//go:build ") {
				return strings.TrimPrefix(c.Text, "//go:build ")
			}
		}
		if cg.Pos() > f.Package {
			break
		}
	}
	return ""
}

func recvBase(e ast.Expr) string {
	switch e := e.(type) {
	case *ast.StarExpr:
		return recvBase(e.X)
	case *ast.IndexExpr:
		return recvBase(e.X)
	case *ast.IndexListExpr:
		return recvBase(e.X)
	case *ast.Ident:
		return e.Name
	}
	return ""
}

// typeParams renders a type's parameters: "[K comparable, V any]".
func typeParams(fl *ast.FieldList, expr func(ast.Expr) string) string {
	if fl == nil {
		return ""
	}
	var ps []string
	for _, f := range fl.List {
		var names []string
		for _, n := range f.Names {
			names = append(names, n.Name)
		}
		ps = append(ps, strings.Join(names, ", ")+" "+expr(f.Type))
	}
	return "[" + strings.Join(ps, ", ") + "]"
}

// stripNames drops parameter and result names (not part of the API).
func stripNames(e ast.Expr) ast.Expr {
	ast.Inspect(e, func(n ast.Node) bool {
		if ft, ok := n.(*ast.FuncType); ok {
			for _, fl := range []*ast.FieldList{ft.Params, ft.Results} {
				if fl == nil {
					continue
				}
				var list []*ast.Field
				for _, f := range fl.List {
					for range max(len(f.Names), 1) {
						list = append(list, &ast.Field{Type: f.Type})
					}
				}
				fl.List = list
			}
		}
		return true
	})
	return e
}
