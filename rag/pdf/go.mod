module github.com/threads3/threads3/rag/pdf

go 1.26.0

require (
	github.com/ledongthuc/pdf v0.0.0-20261010181851-4e1f3a8729f5
	github.com/threads3/threads3 v0.4.0
	golang.org/x/text v0.44.0
)

require github.com/santhosh-tekuri/jsonschema/v6 v6.0.3 // indirect

// Local development builds against this checkout; consumers of the module
// get the required release above (replace directives only apply here).
replace github.com/threads3/threads3 => ../..
