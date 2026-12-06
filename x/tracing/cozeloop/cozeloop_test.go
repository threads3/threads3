package cozeloop

import (
	"testing"

	"github.com/threads3/threads3/x/tracing/otel"
)

func TestNew(t *testing.T) {
	if New(otel.Config{}) == nil {
		t.Fatal("nil exporter")
	}
}
