// Custom model: any request → message function is a model.Model with
// model.FromFunc — here a router that sends short questions to a small
// model and everything else to a large one, the kind of policy a gateway
// or a cost budget needs. Streaming providers build their Stream with
// model.NewStream; model/modeltest checks either against the contract
// agents rely on (see main_test.go). Fake models by default; -live routes
// between two real ones resolved from the environment.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/threads3/threads3/cookbook/internal/demo"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// router answers with small when the conversation is short, else with large.
func router(small, large model.Model, picked func(string)) model.Model {
	caps := large.Capabilities()
	return model.FromFunc(model.Info{Provider: "router", Model: "small-or-large"}, caps,
		func(ctx context.Context, req *model.Request) (*schema.Message, error) {
			m := large
			if len(req.Messages) == 1 && len(schema.Text(req.Messages[0].Content)) < 80 {
				m = small
			}
			picked(m.Info().Model)
			s, err := m.Stream(ctx, req)
			if err != nil {
				return nil, err
			}
			return model.Collect(s, nil)
		})
}

func run(ctx context.Context, live bool, out io.Writer) error {
	small := demo.Model(live, fake.Reply("Paris."))
	large := demo.Model(live, fake.Reply("Paris has been the capital since the 10th century, with interruptions."))
	if !live { // name the fakes so the routing shows
		small = fake.New(fake.Config{Info: model.Info{Provider: "fake", Model: "small"}, Steps: []fake.Step{fake.Reply("Paris.")}})
		large = fake.New(fake.Config{Info: model.Info{Provider: "fake", Model: "large"},
			Steps: []fake.Step{fake.Reply("Paris has been the capital since the 10th century, with interruptions.")}})
	}
	m := router(small, large, func(name string) { fmt.Fprintf(out, "routed to %s\n", name) })

	a, err := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose())
	if err != nil {
		return err
	}
	defer a.Close()
	answer, err := a.Run(ctx, "Capital of France?")
	if err != nil {
		return err
	}
	fmt.Fprintln(out, answer)
	return nil
}

func main() {
	live := flag.Bool("live", false, "use real models (provider from the environment)")
	flag.Parse()
	if err := run(context.Background(), *live, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
