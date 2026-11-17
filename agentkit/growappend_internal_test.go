package agentkit

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/schema"
)

func msgN(s string) schema.Message { return schema.Message{ID: s, Role: schema.RoleUser} }

// Two folds from the same older list (forks of a past checkpoint) must
// not write into each other's elements; the first fold from the newest
// list grows it in place.
func TestGrowAppendForkSafe(t *testing.T) {
	ctx := context.Background()
	run, err := kernel.New(Messages).
		AddNode("noop", func(context.Context, kernel.State) (*kernel.Command, error) { return nil, nil }).
		AddEdge(kernel.START, "noop").Compile()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Invoke(ctx, kernel.Thread("f"), kernel.Values(Messages.Set([]schema.Message{msgN("a")}))); err != nil {
		t.Fatal(err)
	}
	snap, err := run.GetState(ctx, kernel.Thread("f"))
	if err != nil {
		t.Fatal(err)
	}
	fork := func(from kernel.Config, id string) []schema.Message {
		cfg, err := run.UpdateState(ctx, from, "", Messages.Set([]schema.Message{msgN(id)}))
		if err != nil {
			t.Fatal(err)
		}
		s, err := run.GetState(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		return Messages.Shared(s.State)
	}
	ids := func(ms []schema.Message) string {
		var out []string
		for _, m := range ms {
			out = append(out, m.ID)
		}
		return fmt.Sprint(out)
	}
	one := fork(snap.Config(), "b")
	two := fork(snap.Config(), "c") // same base: its own elements
	if ids(one) != "[a b]" || ids(two) != "[a c]" {
		t.Fatalf("fork clobbered: %s %s", ids(one), ids(two))
	}
	latest, err := run.GetState(ctx, kernel.Thread("f"))
	if err != nil {
		t.Fatal(err)
	}
	parent := latest.State
	three := fork(latest.Config(), "d") // first fold from the newest list: in place
	if &three[0] != &Messages.Shared(parent)[0] {
		t.Fatal("newest list did not grow in place")
	}
	var forks [][]schema.Message
	for i := range 8 { // later folds from the same list copy
		forks = append(forks, fork(latest.Config(), fmt.Sprint("e", i)))
	}
	if ids(three) != "[a c d]" {
		t.Fatalf("in-place list clobbered: %s", ids(three))
	}
	for i, f := range forks {
		if want := fmt.Sprintf("[a c e%d]", i); ids(f) != want || &f[0] == &three[0] {
			t.Fatalf("fork %d: %s (shares the array: %v)", i, ids(f), &f[0] == &three[0])
		}
	}
	if !slices.Equal([]string{ids(Messages.Shared(parent))}, []string{"[a c]"}) {
		t.Fatalf("parent changed: %s", ids(Messages.Shared(parent)))
	}
}
