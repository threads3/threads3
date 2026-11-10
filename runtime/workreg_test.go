package runtime

import (
	"context"
	"testing"
)

// A run claimed again on the same engine (re-queued under a live worker by
// another engine's cancel) supersedes the old worker: its work is stopped,
// and the old worker leaving does not unregister the new one.
func TestRegisterWorkSupersedesTheOldWorker(t *testing.T) {
	e := &Engine{workCtx: map[string]*workReg{}, workScope: map[string]string{}}
	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	old := e.registerWork("r", cancel1)
	e.workScope["r"] = "s"
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	cur := e.registerWork("r", cancel2)
	if ctx1.Err() == nil {
		t.Fatal("the superseded worker's work was not stopped")
	}
	e.unregisterWork("r", old)
	if e.workCtx["r"] != cur || e.workScope["r"] != "s" {
		t.Fatal("the old worker unregistered the new one")
	}
	e.cancelWork("r")
	if ctx2.Err() == nil {
		t.Fatal("cancel did not reach the current worker")
	}
}
