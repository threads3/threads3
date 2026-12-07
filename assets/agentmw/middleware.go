// Package agentmw records digest-pinned asset refs on every successful
// model response through agent middleware.
package agentmw

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/assets"
	"github.com/threads3/threads3/log"
)

// Record is the payload of the assets.refs log entry.
type Record struct {
	Refs []assets.Ref `json:"refs"`
}

// RecordEntry is committed atomically with the model response it describes.
var RecordEntry = log.Register[Record]("assets.refs", func(r Record) error {
	return ValidateRefs(r.Refs)
})

// ValidateRefs checks that refs are safe to record: syntactically valid,
// non-empty, concrete and digest-pinned.
func ValidateRefs(refs []assets.Ref) error {
	if len(refs) == 0 {
		return fmt.Errorf("assets: empty refs")
	}
	seen := map[string]string{}
	for _, ref := range refs {
		if err := assets.ValidateRef(ref); err != nil {
			return err
		}
		if ref.Version == "" || ref.Version == "latest" || ref.Digest == "" {
			return fmt.Errorf("assets: ref %s/%s is not exact", ref.Kind, ref.Name)
		}
		key := ref.Kind + "\x00" + ref.Name + "\x00" + ref.Version
		if digest, ok := seen[key]; ok && digest != ref.Digest {
			return fmt.Errorf("assets: ref %s/%s@%s has conflicting digests", ref.Kind, ref.Name, ref.Version)
		}
		seen[key] = ref.Digest
	}
	return nil
}

type middleware struct {
	refs  []assets.Ref
	entry log.Entry
	err   error
}

// New returns middleware recording refs on every model response. Refs must
// already be exact (concrete version and digest); resolve labels before
// constructing it. Duplicate refs are removed deterministically.
func New(refs ...assets.Ref) agent.Middleware {
	cp := slices.Clone(refs)
	slices.SortFunc(cp, func(a, b assets.Ref) int {
		if a.Kind != b.Kind {
			return strings.Compare(a.Kind, b.Kind)
		}
		if a.Name != b.Name {
			return strings.Compare(a.Name, b.Name)
		}
		if a.Version != b.Version {
			return strings.Compare(a.Version, b.Version)
		}
		return strings.Compare(a.Digest, b.Digest)
	})
	cp = slices.CompactFunc(cp, func(a, b assets.Ref) bool { return a == b })
	m := &middleware{refs: cp}
	m.err = ValidateRefs(cp)
	entry, err := RecordEntry.New(Record{Refs: cp})
	if m.err == nil {
		m.err = err
	}
	m.entry = entry
	return m
}

// Name implements agent.Middleware.
func (m *middleware) Name() string { return "assets" }

// WrapModel implements agent.ModelWrapper.
func (m *middleware) WrapModel(next agent.ModelHandler) agent.ModelHandler {
	return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
		if m.err != nil {
			return nil, m.err
		}
		resp, err := next(ctx, req)
		if resp == nil || err != nil {
			return resp, err
		}
		cp := *resp
		cp.Entries = append(slices.Clone(resp.Entries), m.entry)
		return &cp, nil
	}
}

// Refs returns the exact refs this middleware records.
func Refs(mw agent.Middleware) []assets.Ref {
	if m, ok := mw.(*middleware); ok {
		return slices.Clone(m.refs)
	}
	return nil
}
