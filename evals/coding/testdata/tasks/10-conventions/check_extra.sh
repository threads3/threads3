# sentinel declared in errors.go
grep -q "ErrInvalidPort" config/errors.go || { echo "ErrInvalidPort not declared in config/errors.go"; exit 1; }
# no direct printing/logging in library code
if grep -nE '\b(fmt\.Print|log\.)' config/*.go | grep -v '_test.go'; then echo "direct printing in library package"; exit 1; fi
# a table-driven test for ParsePort exists among the agent's tests (hidden tests excluded)
grep -l "ParsePort" config/*_test.go | grep -v hidden_test.go | xargs -r grep -lE '\[\]struct|map\[string\]' | grep -q . || { echo "no table-driven ParsePort test"; exit 1; }
