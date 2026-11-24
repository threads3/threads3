package docker

import (
	"context"
	"os/exec"
	"testing"
	"time"

	"github.com/threads3/threads3/integrations/sandbox/remotebox/remoteboxtest"
)

// TestContract runs the remotebox contract on real containers when a
// container CLI with the default image is available (skipped under -short).
func TestContract(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping real container test in -short mode")
	}
	d := New(Config{})
	bin, err := d.binary()
	if err != nil {
		t.Skip(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if exec.CommandContext(ctx, bin, "image", "inspect", DefaultImage).Run() != nil {
		t.Skipf("image %s not present (pull it to run this test)", DefaultImage)
	}
	remoteboxtest.Run(t, d, "/home/user/workspace")
	remoteboxtest.RunExecutor(t, d, "/home/user/workspace")
}

func TestDeepProvider(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping real container test in -short mode")
	}
	d := New(Config{})
	bin, err := d.binary()
	if err != nil || exec.Command(bin, "image", "inspect", DefaultImage).Run() != nil {
		t.Skip("no container CLI / image")
	}
	remoteboxtest.RunDeep(t, d)
}

func TestConfigDefaults(t *testing.T) {
	d := New(Config{})
	if d.Name() != "Docker" {
		t.Fatalf("Name() = %q, want Docker", d.Name())
	}
}
