package modal

import (
	"os"
	"testing"

	"github.com/threads3/framework/integrations/sandbox/remotebox/remoteboxtest"
)

// TestLiveContract runs the remotebox contract on Modal (needs
// MODAL_TOKEN_ID / MODAL_TOKEN_SECRET; creates and terminates sandboxes).
func TestLiveContract(t *testing.T) {
	if os.Getenv("MODAL_TOKEN_ID") == "" || os.Getenv("THREADS3_LIVE") == "" {
		t.Skip("set MODAL_TOKEN_ID, MODAL_TOKEN_SECRET and THREADS3_LIVE=1")
	}
	d := New(Config{})
	remoteboxtest.Run(t, d, "/home/user/workspace")
	remoteboxtest.RunExecutor(t, d, "/home/user/workspace")
	remoteboxtest.RunDeep(t, d)
}

func TestDefaults(t *testing.T) {
	d := New(Config{})
	if d.cfg.App != "threads3-sandboxes" || d.cfg.Image != "debian:bookworm-slim" || d.cfg.MaxLifetime.Hours() != 24 || d.Name() != "Modal" {
		t.Fatalf("%+v", d.cfg)
	}
}
