package skills

import (
	"context"
	"time"
)

// Watch re-scans dirs every interval and calls onChange with the new
// catalog whenever its Fingerprint differs from the last one (skills
// added, removed or edited — no restart needed). It returns when ctx ends.
func Watch(ctx context.Context, interval time.Duration, onChange func(*Catalog), dirs ...string) {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	last := Load(dirs...).Fingerprint()
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		c := Load(dirs...)
		if fp := c.Fingerprint(); fp != last {
			last = fp
			onChange(c)
		}
	}
}
