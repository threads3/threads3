package runtime_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

func TestSetModelAndRemoveModelAtRunTime(t *testing.T) {
	st := testStore(t)
	e := newEngine(t, st, fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("from-default")}}}), regWith(t))
	// an unregistered model fails the run cleanly
	def := autoDef()
	def.Model = "dyn"
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("hi")})
	if err != nil {
		t.Fatal(err)
	}
	v := mustTerminal(t, e, ref.RunID, store.RunFailed)
	if v.Error == nil || v.Error.Code != schema.CodeCapabilityMissing || v.Error.Message == "" {
		t.Fatalf("error: %+v", v.Error)
	}
	if _, ok := e.ModelInfo("dyn"); ok {
		t.Fatal("ModelInfo of an unregistered model")
	}
	// register it: the next run uses it
	e.SetModel("dyn", fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("from-dyn")}}}))
	if _, ok := e.ModelInfo("dyn"); !ok {
		t.Fatal("ModelInfo after SetModel")
	}
	if names := e.ModelNames(); len(names) != 2 {
		t.Fatalf("names %v", names)
	}
	ref, _ = e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("hi")})
	v = mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	if v.Result != "from-dyn" {
		t.Fatalf("result %q", v.Result)
	}
	// remove it: a new run fails with a clear message, nothing panics
	e.RemoveModel("dyn")
	ref, _ = e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("again")})
	v = mustTerminal(t, e, ref.RunID, store.RunFailed)
	if v.Error == nil || v.Error.Code != schema.CodeCapabilityMissing || !strings.Contains(v.Error.Message, `model "dyn" is not registered`) {
		t.Fatalf("after removal: %+v", v.Error)
	}
	e.RemoveModel("never-existed") // no-op
}

func TestConcurrentSetAndRemoveModelDuringRuns(t *testing.T) {
	st := testStore(t)
	steps := make([]fake.Step, 40)
	for i := range steps {
		steps[i] = fake.Step{Message: textMsg("ok")}
	}
	e := newEngine(t, st, fake.New(fake.Config{Steps: steps}), regWith(t))
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				name := fmt.Sprintf("m%d", (i+g)%3)
				e.SetModel(name, model.Model(fake.New(fake.Config{Steps: steps})))
				_ = e.ModelNames()
				e.ModelInfo(name)
				e.RemoveModel(name)
			}
		}(g)
	}
	var refs []runtime.RunRef
	for i := 0; i < 6; i++ {
		def := autoDef()
		def.Model = fmt.Sprintf("m%d", i%3) // sometimes registered, sometimes not
		if i%2 == 0 {
			def.Model = ""
		}
		ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("go")})
		if err != nil {
			t.Fatal(err)
		}
		refs = append(refs, ref)
	}
	ctx, cancel := context.WithTimeout(runtime.WithScope(context.Background(), "local"), 30*time.Second)
	defer cancel()
	for _, r := range refs {
		v, err := e.WaitTerminal(ctx, r.RunID)
		if err != nil {
			t.Fatal(err)
		}
		if v.Record.Status == store.RunFailed && v.Record.Error.Code != schema.CodeCapabilityMissing && v.Record.Error.Code != schema.CodeProviderUnavailable {
			t.Fatalf("unexpected failure: %+v", v.Record.Error)
		}
	}
	close(stop)
	wg.Wait()
}
