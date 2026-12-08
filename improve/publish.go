package improve

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/threads3/threads3/assets"
)

type storeError struct{ err error }

func (e storeError) Error() string { return e.err.Error() }
func (e storeError) Unwrap() error { return e.err }

func asStoreError(err error) error {
	if err == nil || errors.Is(err, assets.ErrInvalid) || errors.Is(err, assets.ErrNotFound) {
		return err
	}
	return storeError{err: err}
}

func isStoreError(err error) bool {
	var se storeError
	return errors.As(err, &se)
}

// Immutable prompt-like content may be improved automatically. Executable
// or permission-bearing assets (agent definitions, profiles, middleware
// configuration) are deliberately outside the default boundary.
// DefaultPublishableKinds returns the kinds automatic publication may modify.
func DefaultPublishableKinds() []string {
	return []string{"prompt", "skill", "tool_desc"}
}

// ApplyCandidate resolves the candidate's base asset and applies its patch.
// It does not write the store.
func ApplyCandidate(ctx context.Context, store assets.Store, c Candidate) (base assets.Asset, patched []byte, err error) {
	if store == nil {
		return assets.Asset{}, nil, errors.New("improve: nil asset store")
	}
	if err := c.Patch.Validate(); err != nil {
		return assets.Asset{}, nil, err
	}
	if err := assets.ValidateRef(assets.Ref{Kind: c.Asset.Kind, Name: c.Asset.Name}); err != nil {
		return assets.Asset{}, nil, err
	}
	baseRef := assets.Ref{Kind: c.Asset.Kind, Name: c.Asset.Name}
	if c.Base.Kind != "" {
		baseRef = c.Base
	}
	base, err = store.Get(ctx, baseRef)
	if err != nil {
		if !errors.Is(err, assets.ErrNotFound) {
			return assets.Asset{}, nil, asStoreError(err)
		}
		if c.Base.Kind != "" && !c.BaseMissing {
			return assets.Asset{}, nil, fmt.Errorf("improve: immutable base %s/%s@%s is missing", c.Base.Kind, c.Base.Name, c.Base.Version)
		}
		base = assets.Asset{Kind: c.Asset.Kind, Name: c.Asset.Name, MediaType: "text/markdown"}
	} else if c.BaseMissing {
		return assets.Asset{}, nil, errors.New("improve: asset appeared after evaluation; re-run improvement")
	}
	patched, err = c.Patch.Apply(base.Data)
	if err != nil {
		return assets.Asset{}, nil, err
	}
	return base, patched, nil
}

func publishableKind(kind string, allowed []string) bool {
	if len(allowed) == 0 {
		allowed = DefaultPublishableKinds()
	}
	for _, k := range allowed {
		if kind == k {
			return true
		}
	}
	return false
}

// ResolveCandidate pins the target asset to the exact immutable version
// used for evaluation. A missing target is valid for newly distilled skills.
func ResolveCandidate(ctx context.Context, store assets.Store, c Candidate) (Candidate, error) {
	if store == nil {
		return c, errors.New("improve: nil asset store")
	}
	a, err := store.Get(ctx, assets.Ref{Kind: c.Asset.Kind, Name: c.Asset.Name})
	if err != nil {
		if errors.Is(err, assets.ErrNotFound) {
			c.BaseMissing = true
			c.Base = assets.Ref{}
			return c, nil
		}
		return c, asStoreError(err)
	}
	c.Base = a.Ref()
	c.BaseMissing = false
	return c, nil
}

// PublishCandidate stores the patched content as a new immutable version and
// moves label to it. label defaults to candidate. Production publication is
// a separate explicit label move done by passing label "prod".
func PublishCandidate(ctx context.Context, store assets.Store, c Candidate, label string, allowedKinds []string, provenance map[string]string) (assets.Ref, error) {
	if store == nil {
		return assets.Ref{}, errors.New("improve: nil asset store")
	}
	if err := assets.ValidateRef(assets.Ref{Kind: c.Asset.Kind, Name: c.Asset.Name}); err != nil {
		return assets.Ref{}, err
	}
	if !publishableKind(c.Asset.Kind, allowedKinds) {
		return assets.Ref{}, fmt.Errorf("improve: asset kind %q is not publishable", c.Asset.Kind)
	}
	var base assets.Asset
	var patched []byte
	var err error
	if c.BaseMissing {
		base = assets.Asset{Kind: c.Asset.Kind, Name: c.Asset.Name, MediaType: "text/markdown"}
		patched, err = c.Patch.Apply(nil)
	} else {
		base, patched, err = ApplyCandidate(ctx, store, c)
	}
	if err != nil {
		return assets.Ref{}, err
	}
	if label == "" {
		label = "candidate"
	}
	if err := assets.ValidateLabel(label); err != nil {
		return assets.Ref{}, err
	}
	if label != "prod" {
		ls, ok := store.(assets.LabelStore)
		if !ok {
			return assets.Ref{}, assets.ErrNoLabeler
		}
		if _, err := ls.ResolveLabel(ctx, c.Asset.Kind, c.Asset.Name, "prod"); err != nil {
			if errors.Is(err, assets.ErrNotFound) {
				return assets.Ref{}, errors.New("improve: staged publication requires an existing prod label; label the current production version or promote explicitly")
			}
			return assets.Ref{}, asStoreError(err)
		}
	}
	meta := map[string]string{}
	for k, v := range base.Metadata {
		meta[k] = v
	}
	for k, v := range provenance {
		if strings.TrimSpace(k) != "" {
			meta[k] = v
		}
	}
	meta["improve.optimizer"] = c.Optimizer
	meta["improve.reason"] = c.Reason
	if len(c.Signals) != 0 {
		meta["improve.signals"] = strings.Join(c.Signals, ",")
	}
	a := assets.Asset{Kind: c.Asset.Kind, Name: c.Asset.Name, MediaType: base.MediaType, Data: patched, Metadata: meta}
	if a.MediaType == "" {
		a.MediaType = "text/markdown"
	}
	if c.Base.Kind != "" || c.BaseMissing {
		latest, latestErr := store.Get(ctx, assets.Ref{Kind: c.Asset.Kind, Name: c.Asset.Name})
		if c.BaseMissing {
			if latestErr == nil {
				if samePublishedAsset(latest, a) {
					if err := verifyPublishParent(ctx, store, latest.Ref(), c); err != nil {
						return assets.Ref{}, err
					}
					if err := store.Label(ctx, latest.Ref(), label); err != nil {
						return assets.Ref{}, asStoreError(err)
					}
					return latest.Ref(), nil
				}
				return assets.Ref{}, errors.New("improve: asset appeared after evaluation; re-run improvement")
			}
			if !errors.Is(latestErr, assets.ErrNotFound) {
				return assets.Ref{}, asStoreError(latestErr)
			}
		} else {
			if latestErr != nil {
				return assets.Ref{}, asStoreError(latestErr)
			}
			if latest.Ref() != c.Base {
				if samePublishedAsset(latest, a) {
					if err := verifyPublishParent(ctx, store, latest.Ref(), c); err != nil {
						return assets.Ref{}, err
					}
					if err := store.Label(ctx, latest.Ref(), label); err != nil {
						return assets.Ref{}, asStoreError(err)
					}
					return latest.Ref(), nil
				}
				return assets.Ref{}, errors.New("improve: asset changed after evaluation; re-run improvement")
			}
		}
	}
	ref, err := store.Put(ctx, a, "improve: "+c.Optimizer)
	if err != nil {
		return assets.Ref{}, asStoreError(err)
	}
	if err := verifyPublishParent(ctx, store, ref, c); err != nil {
		return assets.Ref{}, err
	}
	if err := store.Label(ctx, ref, label); err != nil {
		return assets.Ref{}, asStoreError(err)
	}
	return ref, nil
}

func samePublishedAsset(got assets.Asset, want assets.Asset) bool {
	if got.Kind != want.Kind || got.Name != want.Name || got.MediaType != want.MediaType || !bytes.Equal(got.Data, want.Data) {
		return false
	}
	if len(got.Metadata) != len(want.Metadata) {
		return false
	}
	for k, v := range want.Metadata {
		if got.Metadata[k] != v {
			return false
		}
	}
	return true
}

// verifyPublishParent detects a concurrent write that slipped between the
// pre-publish latest check and Put. Stores do not expose compare-and-swap,
// so publication never labels a version whose parent is not the evaluated
// base. The concurrent versions themselves remain immutable history.
func verifyPublishParent(ctx context.Context, store assets.Store, ref assets.Ref, c Candidate) error {
	if c.Base.Kind == "" && !c.BaseMissing {
		return nil
	}
	if !c.BaseMissing && ref == c.Base {
		return nil
	}
	history, err := store.History(ctx, c.Asset.Kind, c.Asset.Name)
	if err != nil {
		return asStoreError(err)
	}
	if len(history) == 0 || history[0].Ref != ref {
		return errors.New("improve: asset changed while publishing; re-run improvement")
	}
	if c.BaseMissing {
		if len(history) != 1 {
			return errors.New("improve: asset appeared while publishing; re-run improvement")
		}
		return nil
	}
	if len(history) > 1 && history[1].Ref != c.Base {
		return errors.New("improve: asset changed while publishing; re-run improvement")
	}
	return nil
}

// Rollback moves label to the newest version older than the version label
// currently resolves to. It returns that older exact ref.
func Rollback(ctx context.Context, store assets.Store, kind, name, label string) (assets.Ref, error) {
	if store == nil {
		return assets.Ref{}, errors.New("improve: nil asset store")
	}
	if label == "" {
		label = "prod"
	}
	ls, ok := store.(assets.LabelStore)
	if !ok {
		return assets.Ref{}, assets.ErrNoLabeler
	}
	cur, err := ls.ResolveLabel(ctx, kind, name, label)
	if err != nil {
		return assets.Ref{}, err
	}
	history, err := store.History(ctx, kind, name)
	if err != nil {
		return assets.Ref{}, err
	}
	idx := -1
	for i, v := range history {
		if v.Ref.Version == cur.Version {
			idx = i
			break
		}
	}
	if idx < 0 {
		return assets.Ref{}, fmt.Errorf("improve: label %s resolves outside history of %s/%s", label, kind, name)
	}
	if idx+1 >= len(history) {
		return assets.Ref{}, errors.New("improve: no older version to roll back to")
	}
	prev := history[idx+1].Ref
	if err := store.Label(ctx, prev, label); err != nil {
		return assets.Ref{}, err
	}
	return prev, nil
}
