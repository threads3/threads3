package agent

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
	"strings"
	"testing"

	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/sandbox"
)

func TestDigestStableAcrossToolOrder(t *testing.T) {
	a := Definition{
		Name:         "x",
		Instructions: "do things",
		Tools:        []string{"b", "a", "c"},
		Policy:       policy.Config{Mode: policy.ModeAutoEdit},
	}
	b := a
	b.Tools = []string{"c", "a", "b"}
	if a.Digest() != b.Digest() {
		t.Fatal("digest should ignore tool order")
	}
	// Receiver's slice not mutated.
	if a.Tools[0] != "b" {
		t.Fatalf("tools mutated: %v", a.Tools)
	}
}

func TestDigestChangesOnContent(t *testing.T) {
	a := Definition{Name: "x", Instructions: "one"}
	b := Definition{Name: "x", Instructions: "two"}
	if a.Digest() == b.Digest() {
		t.Fatal("digest should differ")
	}
	c := a
	c.Thinking = &model.Thinking{Effort: "high"}
	if a.Digest() == c.Digest() {
		t.Fatal("digest should differ with thinking")
	}
}

func TestDigestDeterministic(t *testing.T) {
	// two independently built values, map keys inserted in different orders
	build := func(keys ...string) Definition {
		d := Definition{Name: "x", Tools: []string{"t"}, Model: "m", Extensions: map[string]json.RawMessage{}}
		for _, k := range keys {
			d.Extensions[k] = json.RawMessage(`{"k":"` + k + `"}`)
		}
		return d
	}
	d := build("a", "b", "c", "d", "e")
	if d.Digest() != build("e", "d", "c", "b", "a").Digest() {
		t.Fatal("digest not deterministic")
	}
	if d.Digest() == build("a", "b", "c", "d").Digest() {
		t.Fatal("digest ignores extensions")
	}
	if len(d.Digest()) != 64 {
		t.Fatalf("digest len = %d", len(d.Digest()))
	}
}

func TestNormalizeDefaults(t *testing.T) {
	d := Definition{Name: "x"}
	n := d.Normalize()
	if n.Budget.MaxTurns != DefaultMaxTurns {
		t.Fatalf("max_turns = %d", n.Budget.MaxTurns)
	}
	if d.Budget.MaxTurns != 0 {
		t.Fatal("receiver mutated")
	}
	// Explicit value preserved.
	if (Definition{Budget: Budget{MaxTurns: 7}}).Normalize().Budget.MaxTurns != 7 {
		t.Fatal("explicit MaxTurns lost")
	}
	// MaxTurns 0 and 50 digest identically.
	a := Definition{Name: "x"}
	b := Definition{Name: "x", Budget: Budget{MaxTurns: DefaultMaxTurns}}
	if a.Digest() != b.Digest() {
		t.Fatal("default should not change digest")
	}
}

// TestDigestUnchangedWithoutNewFields pins the digest of a definition
// that predates SubAgents/Extensions: adding the fields must not change
// existing digests.
func TestDigestUnchangedWithoutNewFields(t *testing.T) {
	d := Definition{
		Name: "coding", Instructions: "do the work", Tools: []string{"b", "a"},
		Policy: policy.Config{Mode: policy.ModeAutoEdit},
	}
	const want = "ef61b78cf8cb156a455b6b9ad4643480f2ae8307aaa8300f489ed199e3588c89"
	if got := d.Digest(); got != want {
		t.Fatalf("digest = %s", got)
	}
	// And it equals the digest computed by the pre-SubAgents canonical form.
	n := d.Normalize()
	tools := append([]string(nil), n.Tools...)
	sort.Strings(tools)
	legacy := struct {
		Name            string          `json:"name"`
		Instructions    string          `json:"instructions"`
		Tools           []string        `json:"tools"`
		Model           string          `json:"model,omitempty"`
		Budget          Budget          `json:"budget"`
		MaxOutputTokens int             `json:"max_output_tokens,omitempty"`
		Thinking        *model.Thinking `json:"thinking,omitempty"`
		Policy          policy.Config   `json:"policy"`
		Sandbox         sandbox.Mode    `json:"sandbox,omitempty"`
		SandboxNetwork  bool            `json:"sandbox_network,omitempty"`
		Graph           string          `json:"graph,omitempty"`
		Environment     string          `json:"environment,omitempty"`
	}{n.Name, n.Instructions, tools, n.Model, n.Budget, n.MaxOutputTokens, n.Thinking,
		n.Policy, n.Sandbox, n.SandboxNetwork, n.Graph, n.Environment}
	b, _ := json.Marshal(legacy)
	sum := sha256.Sum256(b)
	if hex.EncodeToString(sum[:]) != want {
		t.Fatalf("legacy digest = %s, pinned %s", hex.EncodeToString(sum[:]), want)
	}
}

func TestDigestCoversSubAgentsAndExtensions(t *testing.T) {
	base := Definition{Name: "a", Policy: policy.Config{Mode: policy.ModeSuggest}}
	withSub := base
	withSub.SubAgents = NamedSubAgents("x", "y")
	reordered := base
	reordered.SubAgents = NamedSubAgents("y", "x")
	withExt := base
	withExt.Extensions = map[string]json.RawMessage{"ns": json.RawMessage(`{"k":1}`)}
	if base.Digest() == withSub.Digest() || base.Digest() == withExt.Digest() {
		t.Fatal("new fields not part of the digest")
	}
	if withSub.Digest() != reordered.Digest() {
		t.Fatal("sub-agent order should not matter")
	}
}

func TestDigestUnchangedWithoutWorkdir(t *testing.T) {
	// computed on the code before the optional fields after Workdir
	d := Definition{Name: "coding", Instructions: "be helpful", Tools: []string{"write_file", "bash", "read_file"}, Model: "m1",
		Policy: policy.Config{Mode: policy.ModeAutoEdit}, Sandbox: sandbox.ModeWorkspaceWrite, SubAgents: NamedSubAgents("b", "a")}
	if got := d.Digest(); got != "918481e7717322c155e19025f0ba2ab83295938bd89c58b5b6bd961e0e2e5197" {
		t.Fatalf("digest of an existing definition changed: %s", got)
	}
	if got := (Definition{Name: "x"}).Digest(); got != "cb78474321dbebfe3879abb15b65bfa02a22f6f54d7ff2058cf7f1b081d6d553" {
		t.Fatalf("digest of a bare definition changed: %s", got)
	}
	raw, _ := json.Marshal(d)
	if strings.Contains(string(raw), "workdir") {
		t.Fatalf("empty Workdir must not be encoded: %s", raw)
	}
	d.Workdir = "/x"
	if d.Digest() == "a712b75f7d20d93df3a6dd939da94d73b0f2d4dfbbc14769f5c824d3a77083f9" {
		t.Fatal("a Workdir must change the digest")
	}
}

// The structured answer is part of what an agent is: changing only its
// schema must change the digest (publishing compares digests).
func TestDigestCoversOutput(t *testing.T) {
	a := Definition{Name: "x", Output: &OutputSpec{Schema: json.RawMessage(`{"type":"object"}`)}}
	b := Definition{Name: "x", Output: &OutputSpec{Schema: json.RawMessage(`{"type":"object","required":["a"]}`)}}
	if a.Digest() == b.Digest() || a.Digest() == (Definition{Name: "x"}).Digest() {
		t.Fatal("Output must change the digest")
	}
	c := Definition{Name: "x", Output: &OutputSpec{Name: OutputName, Schema: json.RawMessage(`{"type": "object"}`)}}
	if a.Digest() != c.Digest() {
		t.Fatal("the default name and schema whitespace must not change the digest")
	}
}
