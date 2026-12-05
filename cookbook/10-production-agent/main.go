// Production agent template: combines durable session-log persistence,
// multitask serialization, fallback + cost budget governance, middleware
// chain introspection (a.Chain()), human-in-the-loop approval, and
// mid-flight crash reconciliation (KindOutcomeUnknown) for non-idempotent
// external tools.
//
// In production, replace log.NewMemory() with a SQL session store:
// bridge any store sub-module (postgres.Open / mysql / sqlite) with
// Store.SQLDB into log.NewSQL — same database, cross-process thread
// leases included. log.NewJSONL(dir) is the zero-dependency file
// option for single-process deployments.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"sync/atomic"

	"github.com/threads3/threads3/cookbook/internal/demo"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/tool"
)

func run(ctx context.Context, live bool, out io.Writer) error {
	sessions := log.NewMemory()

	type deployIn struct {
		Version string `json:"version" desc:"Release tag to deploy"`
	}
	type notifyIn struct {
		Channel string `json:"channel" desc:"Notification channel"`
		Text    string `json:"text" desc:"Release note"`
	}

	var deployCalls, notifyCalls atomic.Int32
	deploy := tool.External("deploy", "Deploy a release version to production",
		func(_ context.Context, in deployIn) (string, error) {
			deployCalls.Add(1)
			return "deployed " + in.Version, nil
		})

	// Simulate a mid-flight crash on the first notification attempt: the
	// external API call starts and ctx cancels before the result is recorded.
	runCtx, crashRun := context.WithCancel(ctx)
	notify := tool.External("notify_release", "Send release announcement to a channel",
		func(tctx context.Context, in notifyIn) (string, error) {
			if notifyCalls.Add(1) == 1 && !live {
				crashRun()
				<-tctx.Done()
				return "", tctx.Err()
			}
			return "announced in " + in.Channel, nil
		})

	primary := demo.Model(live,
		fake.Call("deploy", deployIn{Version: "v1.4.0"}),
		fake.Call("notify_release", notifyIn{Channel: "#releases", Text: "v1.4.0 is live"}),
		fake.Reply("v1.4.0 deployed and announced."),
	)
	backup := fake.Script(fake.Reply("Fallback summary."))

	a, err := deep.New(primary,
		deep.WithName("release-manager"),
		deep.WithSystemPrompt("You are a release manager. Deploy the requested version, then notify #releases."),
		deep.WithSessionStore(sessions),
		deep.WithMultitask(durable.MultitaskEnqueue),
		deep.WithoutGeneralPurpose(),
		deep.WithTools(deploy, notify),
		deep.WithInterruptOn("deploy"),
		deep.WithMiddleware(deep.ModelFallback(backup)),
	)
	if err != nil {
		return err
	}
	defer a.Close()

	// 1. Inspect the active middleware stack at startup.
	chain := a.Chain()
	fmt.Fprintf(out, "chain: %d middleware\n", len(chain.Entries))

	// 2. Start the release; deploy pauses for human approval.
	const thread = "release-v1-4-0"
	res, err := a.Chat(runCtx, thread, "Deploy v1.4.0 and notify #releases")
	if err != nil {
		return err
	}
	if res.Interrupted() {
		for _, req := range deep.Requests(res) {
			fmt.Fprintf(out, "approval required: tool=%s\n", req.Tool)
		}
		// Approve deploy; in offline mode notify_release then crashes mid-flight.
		res, err = a.Approve(runCtx, thread, res)
		if err != nil && !live {
			fmt.Fprintf(out, "simulated mid-flight crash: %v\n", err)
			// 3. Recover on a fresh context: durable replay detects the open effect mark
			// and pauses with KindOutcomeUnknown instead of blindly re-running it.
			res, err = a.Continue(ctx, thread)
			if err != nil {
				return fmt.Errorf("continue after crash: %w", err)
			}
			if res.Status == deep.StatusOutcomeUnknown && len(res.Pending) != 0 {
				fmt.Fprintf(out, "reconciling outcome-unknown effect\n")
				res, err = a.Reconcile(ctx, thread, res.Pending[0].Key, durable.Verdict{Applied: true, Result: tool.TextResult("verified posted in #releases", false), Note: "verified posted in #releases"})
				if err != nil {
					return fmt.Errorf("reconcile: %w", err)
				}
			}
		} else if err != nil {
			return err
		}
	}

	fmt.Fprintf(out, "reply: %s\n", res.Text())
	fmt.Fprintf(out, "executions: deploy=%d notify=%d\n", deployCalls.Load(), notifyCalls.Load())
	return nil
}

func main() {
	live := flag.Bool("live", false, "use a real provider (needs API key env)")
	flag.Parse()
	if err := run(context.Background(), *live, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
