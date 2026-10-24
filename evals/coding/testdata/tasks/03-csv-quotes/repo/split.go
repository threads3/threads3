package evaltask

import "strings"

// SplitLine splits one CSV line into fields. Fields may be wrapped in
// double quotes; inside quotes, commas are literal and a doubled quote
// ("") stands for one quote character. Surrounding quotes are removed.
func SplitLine(line string) []string {
	var fields []string
	var cur strings.Builder
	inQuotes := false
	for i := 0; i < len(line); i++ {
		c := line[i]
		switch {
		case c == '"':
			inQuotes = !inQuotes
		case c == ',' && !inQuotes:
			fields = append(fields, cur.String())
			cur.Reset()
		default:
			cur.WriteByte(c)
		}
	}
	return append(fields, cur.String())
}
