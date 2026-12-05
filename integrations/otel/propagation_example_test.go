package otel_test

import (
	"net/http"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/integrations/otel"
)

// Agents invoked while serving a request trace under the caller's span.
func ExamplePropagate() {
	exp, err := otel.FromEnv("support-bot") // OTEL_EXPORTER_OTLP_ENDPOINT
	if err != nil {
		panic(err)
	}
	defer exp.Close()
	a, err := agent.New(agent.Config{Model: fake.Script(fake.Reply("hi")), Middleware: []agent.Middleware{exp.Middleware()}})
	if err != nil {
		panic(err)
	}
	http.Handle("/chat", otel.Propagate(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		res, err := a.Invoke(r.Context(), r.FormValue("thread"), agent.Prompt(r.FormValue("q")))
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte(res.Text()))
	})))
}
