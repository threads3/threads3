package runtime

import (
	"testing"

	"github.com/threads3/framework/i18n"
	"github.com/threads3/framework/i18n/zh"
)

// Consecutive handoffs are counted from stored results in any language
// they were written in.
func TestIsHandoffResult(t *testing.T) {
	for _, r := range []string{"Handed off to billing", "已交接给 billing"} {
		if !isHandoffResult(r) {
			t.Errorf("%q not recognized", r)
		}
	}
	i18n.SetDefault(zh.Catalog)
	defer i18n.SetDefault(nil)
	if !isHandoffResult(i18n.T(handoffPrefix)+"x") || !isHandoffResult("Handed off to x") || isHandoffResult("billing answer") {
		t.Fatal("localized prefix")
	}
}
