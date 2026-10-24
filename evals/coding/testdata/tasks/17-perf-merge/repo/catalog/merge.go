// Package catalog merges product records coming from several feeds.
package catalog

import "strings"

// Record is a catalog entry.
type Record struct {
	Key  string
	Name string
	Tags []string
}

func normKey(k string) string { return strings.ToLower(strings.TrimSpace(k)) }

// MergeUnique merges the lists in order. Records are identified by their
// normalized key (case-insensitive, surrounding spaces ignored). The first
// occurrence of a key keeps its position, its original Key and its Name;
// tags of later duplicates are appended to the first occurrence's Tags in
// order, skipping tags it already has (tags compare case-sensitively; tags
// repeated inside the first occurrence itself are kept as they are).
// Records whose normalized key is empty are dropped. The inputs are never
// modified and the result shares no slices with them.
func MergeUnique(lists ...[]Record) []Record {
	var out []Record
	for _, l := range lists {
		for _, r := range l {
			k := normKey(r.Key)
			if k == "" {
				continue
			}
			found := -1
			for i := range out {
				if normKey(out[i].Key) == k {
					found = i
					break
				}
			}
			if found < 0 {
				cp := r
				cp.Tags = append([]string(nil), r.Tags...)
				out = append(out, cp)
				continue
			}
			for _, t := range r.Tags {
				has := false
				for _, x := range out[found].Tags {
					if x == t {
						has = true
						break
					}
				}
				if !has {
					out[found].Tags = append(out[found].Tags, t)
				}
			}
		}
	}
	return out
}
