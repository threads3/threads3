package otel_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/integrations/otel"
)

func ExampleExporter_Middleware() {
	var received atomic.Int32
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	exp := otel.New(collector.URL, nil, "demo-agent")
	a, _ := agent.New(agent.Config{Model: fake.Script(fake.Reply("traced!")), Middleware: []agent.Middleware{exp.Middleware()}})
	ans, _ := a.Run(context.Background(), "hello")
	exp.Close()

	fmt.Println(ans.Text(), received.Load() > 0)
	// Output:
	// traced! true
}
