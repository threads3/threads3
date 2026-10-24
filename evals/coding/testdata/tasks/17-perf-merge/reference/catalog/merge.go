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
	index := map[string]int{}
	tagSets := map[int]map[string]bool{} // built lazily, only for keys seen twice
	for _, l := range lists {
		for _, r := range l {
			k := normKey(r.Key)
			if k == "" {
				continue
			}
			i, ok := index[k]
			if !ok {
				cp := r
				cp.Tags = append([]string(nil), r.Tags...)
				index[k] = len(out)
				out = append(out, cp)
				continue
			}
			set := tagSets[i]
			if set == nil {
				set = make(map[string]bool, len(out[i].Tags))
				for _, t := range out[i].Tags {
					set[t] = true
				}
				tagSets[i] = set
			}
			for _, t := range r.Tags {
				if !set[t] {
					set[t] = true
					out[i].Tags = append(out[i].Tags, t)
				}
			}
		}
	}
	return out
}
