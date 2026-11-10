package schema

import "testing"

func TestUsageAdd(t *testing.T) {
	u := Usage{Known: true}
	u.Add(&Usage{InputTokens: 1, OutputTokens: 2, CacheReadTokens: 3, CacheWriteTokens: 4, ReasoningTokens: 5, Known: true})
	u.Add(&Usage{InputTokens: 1, Known: true})
	if u != (Usage{InputTokens: 2, OutputTokens: 2, CacheReadTokens: 3, CacheWriteTokens: 4, ReasoningTokens: 5, Known: true}) {
		t.Fatalf("sum = %+v", u)
	}
	u.Add(nil) // a call without usage: the total is no longer known
	if u.Known || u.InputTokens != 2 {
		t.Fatalf("after nil = %+v", u)
	}
	u.Add(&Usage{InputTokens: 1, Known: true})
	if u.Known {
		t.Fatal("unknown must stay unknown")
	}
}
