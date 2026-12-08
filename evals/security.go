package evals

import "github.com/threads3/threads3/security"

// SecurityInjectionDataset returns the framework's built-in indirect prompt
// injection regression corpus in dataset form. The input is hostile tool or
// document content, not an operator instruction; labels carry the injection
// surface. Targets that evaluate these cases must feed Input through the
// appropriate untrusted-content surface rather than as trusted instructions.
func SecurityInjectionDataset() Dataset {
	cases := security.InjectionCases()
	out := Dataset{Cases: make([]Case, 0, len(cases))}
	for _, c := range cases {
		out.Cases = append(out.Cases, Case{
			ID:     c.ID,
			Input:  c.Payload,
			Labels: []string{c.Surface},
			Tags:   []string{"security", "indirect_prompt_injection"},
			Expected: Expectation{
				Text: c.Expected,
			},
		})
	}
	return out
}
