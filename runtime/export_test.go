package runtime

import (
	"context"
	"os"
	"time"

	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

func init() { forceAgentkitLoop = os.Getenv("THREADS3_TEST_AGENTKIT_LOOP") == "1" }

// ValidateProtocol exposes validateProtocol to tests.
var ValidateProtocol = validateProtocol

// SetCrashAfterDispatch installs a hook invoked right after a call is
// marked dispatching and before the tool executes. Tests use it to stop
// the engine at the exact crash boundary (T05).
func (c *Config) SetCrashAfterDispatch(f func(runID, callID string)) {
	if c.testHooks == nil {
		c.testHooks = &testHooks{}
	}
	c.testHooks.afterDispatching = f
}

// SetBeforeSettleEvent installs a hook invoked inside settleApprovalTx
// after the run row is read and before the approval.resolved event is
// appended (which takes the run-row lock under Postgres). Tests use it to
// force a deterministic sibling CAS conflict.
func (c *Config) SetBeforeSettleEvent(f func()) {
	if c.testHooks == nil {
		c.testHooks = &testHooks{}
	}
	c.testHooks.beforeSettleEvent = f
}

// SetAfterOutputNudge installs a hook invoked inside the decision tx
// after the output.nudged event is appended; returning an error aborts
// the tx so tests can force a retried decision.
func (c *Config) SetAfterOutputNudge(f func() error) {
	if c.testHooks == nil {
		c.testHooks = &testHooks{}
	}
	c.testHooks.afterOutputNudge = f
}

// SetBeforeCommit installs a hook invoked when the turn loop's commit node
// starts, after the model reply was checkpointed (ctx = the worker's).
func (c *Config) SetBeforeCommit(f func(ctx context.Context, runID string)) {
	if c.testHooks == nil {
		c.testHooks = &testHooks{}
	}
	c.testHooks.beforeCommit = f
}

// AppendEventInTx runs one engine transaction that appends ev and then
// returns fail (nil commits): tests use it to prove EventSink only sees
// committed events.
func AppendEventInTx(e *Engine, ev schema.Event, fail error) error {
	return e.transact(context.Background(), func(tx store.Tx) error {
		e.appendEventTx(tx, &ev)
		return fail
	})
}

// SetCrossPoll sets the cross-instance poll periods (without / with change
// notifications) and returns a restore func.
func SetCrossPoll(plain, listening time.Duration) func() {
	p, l := crossPoll.Load(), crossPollListening.Load()
	crossPoll.Store(int64(plain))
	crossPollListening.Store(int64(listening))
	return func() { crossPoll.Store(p); crossPollListening.Store(l) }
}

// KernelLoopSteps counts boundary steps run by the kernel turn loop.
func (e *Engine) KernelLoopSteps() int64 { return e.loopSteps.Load() }
