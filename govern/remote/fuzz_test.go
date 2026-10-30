package remote

import (
	"encoding/json"
	"testing"
)

// FuzzDecode: no response body makes the decoder panic, and a decision it
// accepts survives a round trip unchanged (what the engine applies is what
// was decoded).
func FuzzDecode(f *testing.F) {
	for _, seed := range []string{
		`{"protocol":"middleware/v1","decision":{"verdict":"deny","reason":"x"}}`,
		`{"protocol":"middleware/v1","decision":{"append_system":"a","remove_tools":["b"],"fold_history":{"through":3,"summary":"s"}}}`,
		`{"protocol":"middleware/v1","decision":{"verdict":"retry","feedback":"f","replace_text":"t"}}`,
		`{"protocol":"middleware/v1","decision":{"input":{"a":1}}}`,
		`{"protocol":"middleware/v1","decision":{"text":"t","append":"a","is_error":true},"note":"n"}`,
		`{"protocol":"middleware/v1"}`, `{}`, `null`, `[]`, `{"protocol":"middleware/v1","decision":null}`,
		`{"protocol":"middleware/v1","decision":{"finish":"","route_model":"m"},"extra":1}`,
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		for _, hook := range SupportedHooks {
			dec, _ := decisionFor(hook)
			if err := decode(body, dec); err != nil {
				continue
			}
			once, err := json.Marshal(dec)
			if err != nil {
				t.Fatalf("%s: accepted decision does not encode: %v", hook, err)
			}
			again, _ := decisionFor(hook)
			if err := json.Unmarshal(once, again); err != nil {
				t.Fatalf("%s: re-decode: %v", hook, err)
			}
			if twice, _ := json.Marshal(again); string(twice) != string(once) {
				t.Fatalf("%s: unstable decision %s vs %s", hook, once, twice)
			}
		}
	})
}
