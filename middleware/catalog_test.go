package middleware

import (
	"encoding/json"
	"os"
	"testing"
)

// Every built-in Config entry is in the catalog, and catalog.json (read by
// the platform and app web UIs' tests) matches it: regenerate with
// THREADS3_UPDATE_CATALOG=1 go test ./middleware -run Catalog.
func TestCatalogCoversConfigAndMatchesGolden(t *testing.T) {
	cat := Catalog()
	keys := builtinKeys()
	if len(cat) != len(keys) {
		t.Fatalf("catalog has %d entries, Config %d built-ins: add the new key to catalogText", len(cat), len(keys))
	}
	for _, e := range cat {
		if !keys[e.Key] || len(e.Schema) == 0 || e.Title == "" || e.Hook == "" {
			t.Fatalf("entry %+v", e)
		}
	}
	b, _ := json.MarshalIndent(cat, "", "  ")
	b = append(b, '\n')
	if os.Getenv("THREADS3_UPDATE_CATALOG") == "1" {
		if err := os.WriteFile("catalog.json", b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	golden, err := os.ReadFile("catalog.json")
	if err != nil || string(golden) != string(b) {
		t.Fatal("catalog.json is stale: THREADS3_UPDATE_CATALOG=1 go test ./middleware -run Catalog")
	}
}
