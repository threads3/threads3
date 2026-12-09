//go:build !darwin && !linux

package coding

import "os/exec"

// Windows and other platforms lack the portable process-group plus start-time
// ownership checks required here. Foreground bash remains available; managed
// background leases fail closed instead of risking an unscoped kill.
const processesSupported = false

func detachProcess(*exec.Cmd)      {}
func processStartToken(int) string { return "" }
func processAlive(int) bool        { return false }
func processGroupAlive(int) bool   { return false }
func lockProcessMetadata(string) (func(), error) {
	return func() {}, nil
}
func signalTermGroup(int) error { return nil }
func signalKillGroup(int) error { return nil }
