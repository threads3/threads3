// Package doccheck holds the tests that keep the framework's prose docs
// (docs/migration.md, README.md, CONTRIBUTING.md) in step with the code:
// every Go identifier they name must exist, every API listed as removed
// must be gone.
package doccheck

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// pkgDirs maps the package names the docs use to their directories
// (relative to the framework root).
var pkgDirs = map[string]string{
	"agent":       "agent",
	"agentkit":    "agentkit",
	"agenthttp":   "agentkit/agenthttp",
	"evals":       "agentkit/evals",
	"multi":       "agentkit/multi",
	"prebuilt":    "agentkit/prebuilt",
	"mwtest":      "agentkit/mwtest",
	"mcpserver":   "mcp/mcpserver",
	"kernel":      "kernel",
	"checkpoint":  "kernel/checkpoint",
	"sqlite":      "kernel/checkpoint/sqlite",
	"storesaver":  "kernel/checkpoint/storesaver",
	"kvstore":     "kernel/kvstore",
	"inspect":     "kernel/inspect",
	"deep":        "deep",
	"host":        "deep/host",
	"kernelgraph": "graph/kernelgraph",
	"graph":       "graph",
	"model":       "model",
	"tool":        "tool",
	"provider":    "integrations/model/provider",
	"fake":        "integrations/model/fake",
	"agenttest":   "agentkit/agenttest",
	"rag":         "rag",
	"openai":      "integrations/embedding/openai",
	"interpreter": "deep/interpreter",
	"modeltest":   "model/modeltest",
	"backend":     "backend",
	"backendtest": "backend/backendtest",
	"otel":        "integrations/otel",
	"schema":      "schema",
	"store":       "store",
	"session":     "session",
	"sessiontest": "session/sessiontest",
}

// exported collects a package's exported names: top-level declarations
// ("Name") and methods / struct fields ("Type.Name"). Test files excluded.
func exported(t *testing.T, dir string) map[string]bool {
	t.Helper()
	fset := token.NewFileSet()
	out := map[string]bool{}
	files, err := filepath.Glob(filepath.Join("..", "..", dir, "*.go"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no Go files in %s: %v", dir, err)
	}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		af, err := parser.ParseFile(fset, f, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range af.Decls {
			switch d := d.(type) {
			case *ast.FuncDecl:
				if d.Recv == nil {
					out[d.Name.Name] = true
				} else if len(d.Recv.List) == 1 {
					out[recvName(d.Recv.List[0].Type)+"."+d.Name.Name] = true
				}
			case *ast.GenDecl:
				for _, s := range d.Specs {
					switch s := s.(type) {
					case *ast.TypeSpec:
						out[s.Name.Name] = true
						if st, ok := s.Type.(*ast.StructType); ok {
							for _, fl := range st.Fields.List {
								for _, n := range fl.Names {
									out[s.Name.Name+"."+n.Name] = true
								}
							}
						}
					case *ast.ValueSpec:
						for _, n := range s.Names {
							out[n.Name] = true
						}
					}
				}
			}
		}
	}
	return out
}

func recvName(e ast.Expr) string {
	switch e := e.(type) {
	case *ast.StarExpr:
		return recvName(e.X)
	case *ast.IndexExpr:
		return recvName(e.X)
	case *ast.IndexListExpr:
		return recvName(e.X)
	case *ast.Ident:
		return e.Name
	}
	return ""
}

var identRe = regexp.MustCompile(`\b([a-z]+)\.([A-Z]\w*)(?:\.([A-Z]\w*))?`)

// TestMigrationGuideNamesRealAPIs: the guide's "Removed" column must name
// APIs that no longer exist; every other identifier must exist.
func TestMigrationGuideNamesRealAPIs(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "docs", "migration.md"))
	if err != nil {
		t.Fatal(err)
	}
	cache := map[string]map[string]bool{}
	names := func(pkg string) map[string]bool {
		if _, ok := cache[pkg]; !ok {
			cache[pkg] = exported(t, pkgDirs[pkg])
		}
		return cache[pkg]
	}
	check := func(text string, wantExists bool, line int) {
		for _, m := range identRe.FindAllStringSubmatch(text, -1) {
			pkg := m[1]
			if _, known := pkgDirs[pkg]; !known {
				continue
			}
			id := m[2]
			if m[3] != "" {
				id += "." + m[3]
			}
			ok := names(pkg)[id]
			switch {
			case wantExists && !ok:
				t.Errorf("line %d: %s.%s does not exist", line, pkg, id)
			case !wantExists && ok:
				t.Errorf("line %d: %s.%s is listed as removed but still exists", line, pkg, id)
			}
		}
	}
	inRemoved := false
	for i, ln := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(ln, "#") {
			inRemoved = strings.Contains(ln, "Removed → replacement")
		}
		if inRemoved && strings.HasPrefix(ln, "| `") {
			cells := strings.Split(ln, "|")
			check(cells[1], false, i+1)
			check(strings.Join(cells[2:], "|"), true, i+1)
			continue
		}
		check(ln, true, i+1)
	}
	if len(cache) < 5 {
		t.Fatalf("checked only %d packages: the guide lost its identifiers?", len(cache))
	}
}

// TestReadmeLinksDocs keeps the core docs reachable from README.md.
func TestReadmeLinksDocs(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	for _, doc := range []string{"docs/README.md", "docs/migration.md", "docs/guides.md", "docs/deep-middleware.md", "cookbook/README.md"} {
		if !strings.Contains(string(b), doc) {
			t.Errorf("README.md does not link %s", doc)
		}
	}
}

var (
	mdLinkRe     = regexp.MustCompile(`\[[^\]]+\]\(([^)\s]+)\)`)
	inlineCodeRe = regexp.MustCompile("`[^`]+`")
)

// TestMarkdownRelativeLinksExist checks that relative Markdown links in
// user-facing docs resolve to existing files or directories.
func TestMarkdownRelativeLinksExist(t *testing.T) {
	docs := []string{"README.md", "CONTRIBUTING.md", "cookbook/README.md", "docs/README.md", "docs/guides.md", "docs/deep-middleware.md", "docs/migration.md"}
	checked := 0
	for _, doc := range docs {
		fullDoc := filepath.Join("..", "..", filepath.FromSlash(doc))
		b, err := os.ReadFile(fullDoc)
		if err != nil {
			t.Fatal(err)
		}
		dir := filepath.Dir(fullDoc)
		inFence := false
		for i, ln := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(strings.TrimSpace(ln), "```") {
				inFence = !inFence
				continue
			}
			if inFence {
				continue
			}
			// Keep link labels intact while stripping standalone inline code spans
			// so Go generic calls like `Output[T](res)` are not treated as links.
			clean := inlineCodeRe.ReplaceAllStringFunc(ln, func(s string) string {
				return strings.Repeat("x", len(s))
			})
			for _, m := range mdLinkRe.FindAllStringSubmatch(clean, -1) {
				target := m[1]
				if strings.HasPrefix(target, "http://") || strings.HasPrefix(target, "https://") ||
					strings.HasPrefix(target, "mailto:") || strings.HasPrefix(target, "#") {
					continue
				}
				if p, _, ok := strings.Cut(target, "#"); ok {
					target = p
				}
				if target == "" {
					continue
				}
				resolved := filepath.Join(dir, filepath.FromSlash(target))
				if _, err := os.Stat(resolved); err != nil {
					t.Errorf("%s:%d: broken relative link %q (%v)", doc, i+1, m[1], err)
				}
				checked++
			}
		}
	}
	if checked < 10 {
		t.Fatalf("checked only %d relative links across user docs", checked)
	}
}

// TestDocsIdentifiersExist checks that every Go identifier mentioned in
// the prose docs (README.md, docs/guides.md, docs/deep-middleware.md)
// for known framework packages exists in the source.
func TestDocsIdentifiersExist(t *testing.T) {
	cache := map[string]map[string]bool{}
	names := func(pkg string) map[string]bool {
		if _, ok := cache[pkg]; !ok {
			cache[pkg] = exported(t, pkgDirs[pkg])
		}
		return cache[pkg]
	}
	for _, doc := range []string{"README.md", "docs/guides.md", "docs/deep-middleware.md"} {
		b, err := os.ReadFile(filepath.Join("..", "..", filepath.FromSlash(doc)))
		if err != nil {
			t.Fatal(err)
		}
		found := 0
		for i, ln := range strings.Split(string(b), "\n") {
			for _, m := range identRe.FindAllStringSubmatch(ln, -1) {
				pkg := m[1]
				if _, known := pkgDirs[pkg]; !known {
					continue
				}
				found++
				id := m[2]
				if m[3] != "" {
					id += "." + m[3]
				}
				if !names(pkg)[id] {
					t.Errorf("%s:%d: %s.%s does not exist", doc, i+1, pkg, id)
				}
			}
		}
		if found < 5 {
			t.Fatalf("checked only %d identifiers in %s", found, doc)
		}
	}
}

var backtickPathRe = regexp.MustCompile("`([a-z][a-z0-9_-]*(?:/[a-z][a-z0-9_-]*)+)`")

// TestContributingPathsExist checks that package paths backtick-quoted in
// CONTRIBUTING.md still exist on disk.
func TestContributingPathsExist(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "CONTRIBUTING.md"))
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	for i, ln := range strings.Split(string(b), "\n") {
		for _, m := range backtickPathRe.FindAllStringSubmatch(ln, -1) {
			p := m[1]
			if strings.HasPrefix(p, "scripts/") || strings.Contains(p, "/") {
				full := filepath.Join("..", "..", filepath.FromSlash(p))
				if _, err := os.Stat(full); err != nil {
					t.Errorf("CONTRIBUTING.md:%d: referenced path %q does not exist", i+1, p)
				}
				checked++
			}
		}
	}
	if checked < 3 {
		t.Fatalf("checked only %d paths in CONTRIBUTING.md", checked)
	}
}
