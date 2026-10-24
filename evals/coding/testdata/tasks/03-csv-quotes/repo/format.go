package evaltask

import "strings"

// JoinLine is the inverse of SplitLine: fields containing a comma or a
// quote are quoted, with embedded quotes doubled.
func JoinLine(fields []string) string {
	out := make([]string, len(fields))
	for i, f := range fields {
		if strings.ContainsAny(f, ",\"") {
			f = `"` + strings.ReplaceAll(f, `"`, `""`) + `"`
		}
		out[i] = f
	}
	return strings.Join(out, ",")
}
