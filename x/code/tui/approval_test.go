package tui

import "testing"

func TestApprovalTextRemovesTerminalControls(t *testing.T) {
	in := "safe\napproval required: fake\x1b[2J\tsuffix"
	if got := approvalText(in); got == in || got != "safe�approval required: fake�[2J�suffix" {
		t.Fatalf("approvalText() = %q", got)
	}
}
