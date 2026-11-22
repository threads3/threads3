package otelsdk_test

import (
	"go.opentelemetry.io/otel"

	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/provider"
	"github.com/threads3/threads3/integrations/otel/otelsdk"
)

// With the application's OpenTelemetry SDK set up (otel.SetTracerProvider,
// otel.SetMeterProvider), agents trace and measure through it; invoked with
// a request's context, their spans nest under the request's span.
func ExampleMiddleware() {
	m, err := provider.Open("anthropic:claude-sonnet-4-5")
	if err != nil {
		panic(err)
	}
	a, err := deep.New(m, deep.WithMiddleware(otelsdk.Middleware(otelsdk.Config{
		TracerProvider: otel.GetTracerProvider(), // the defaults; shown for clarity
		MeterProvider:  otel.GetMeterProvider(),
	})))
	if err != nil {
		panic(err)
	}
	defer a.Close()
}
