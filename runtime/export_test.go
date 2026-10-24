package runtime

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
