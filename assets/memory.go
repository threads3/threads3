package assets

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"
)

type memoryVersion struct {
	asset   Asset
	message string
}

// MemoryStore is an in-memory Store for tests and embedding prototypes.
type MemoryStore struct {
	mu     sync.Mutex
	assets map[string][]memoryVersion
	labels map[string]Ref
}

var _ LabelStore = (*MemoryStore)(nil)

// NewMemoryStore creates an empty in-memory store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{assets: map[string][]memoryVersion{}, labels: map[string]Ref{}}
}

func assetKey(kind, name string) string { return kind + "\x00" + name }
func labelKey(kind, name, label string) string {
	return kind + "\x00" + name + "\x00" + label
}

// Get implements Store.
func (s *MemoryStore) Get(_ context.Context, ref Ref) (Asset, error) {
	if err := ValidateRef(ref); err != nil {
		return Asset{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	versions := s.assets[assetKey(ref.Kind, ref.Name)]
	if len(versions) == 0 {
		return Asset{}, fmt.Errorf("%w: %s/%s", ErrNotFound, ref.Kind, ref.Name)
	}
	var got Asset
	if exactVersion(ref) {
		i := slices.IndexFunc(versions, func(v memoryVersion) bool { return v.asset.Version == ref.Version })
		if i < 0 {
			return Asset{}, fmt.Errorf("%w: %s/%s@%s", ErrNotFound, ref.Kind, ref.Name, ref.Version)
		}
		got = versions[i].asset
	} else if ref.Digest != "" {
		i := -1
		for j := len(versions) - 1; j >= 0; j-- {
			if versions[j].asset.Digest == ref.Digest {
				i = j
				break
			}
		}
		if i < 0 {
			return Asset{}, fmt.Errorf("%w: %s/%s digest %s", ErrNotFound, ref.Kind, ref.Name, ref.Digest)
		}
		got = versions[i].asset
	} else {
		got = versions[len(versions)-1].asset
	}
	if err := digestMismatch(ref, got.Digest); err != nil {
		return Asset{}, err
	}
	return copyAsset(got), nil
}

// Put implements Store. Re-putting the latest content returns that version;
// otherwise a monotonically increasing decimal version is appended.
func (s *MemoryStore) Put(_ context.Context, a Asset, msg string) (Ref, error) {
	if err := validateAsset(a); err != nil {
		return Ref{}, err
	}
	if err := validateMessage(msg); err != nil {
		return Ref{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	key := assetKey(a.Kind, a.Name)
	versions := s.assets[key]
	digest := Digest(a.Data)
	if len(versions) > 0 {
		latest := versions[len(versions)-1].asset
		if latest.Digest == digest && latest.MediaType == a.MediaType && metadataEqual(latest.Metadata, a.Metadata) {
			return latest.Ref(), nil
		}
	}
	n := 1
	if len(versions) > 0 {
		prev, err := strconv.Atoi(versions[len(versions)-1].asset.Version)
		if err == nil {
			n = prev + 1
		}
	}
	a.Version = strconv.Itoa(n)
	a.Digest = digest
	a.CreatedAt = time.Now().UTC()
	versions = append(versions, memoryVersion{asset: copyAsset(a), message: msg})
	s.assets[key] = versions
	return a.Ref(), nil
}

func metadataEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		bv, ok := b[k]
		if !ok || bv != v {
			return false
		}
	}
	return true
}

// History implements Store, newest first.
func (s *MemoryStore) History(_ context.Context, kind, name string) ([]Version, error) {
	if err := ValidateKind(kind); err != nil {
		return nil, err
	}
	if err := ValidateName(name); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	versions := s.assets[assetKey(kind, name)]
	out := make([]Version, 0, len(versions))
	for i := len(versions) - 1; i >= 0; i-- {
		v := versions[i]
		out = append(out, Version{Ref: v.asset.Ref(), Message: v.message, CreatedAt: v.asset.CreatedAt})
	}
	return out, nil
}

// Label implements Store.
func (s *MemoryStore) Label(ctx context.Context, ref Ref, label string) error {
	if err := ValidateLabel(label); err != nil {
		return err
	}
	if !exactVersion(ref) {
		return fmt.Errorf("%w label target version", ErrInvalid)
	}
	a, err := s.Get(ctx, ref)
	if err != nil {
		return err
	}
	ref = a.Ref()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.labels[labelKey(ref.Kind, ref.Name, label)] = ref
	return nil
}

// ResolveLabel implements LabelStore.
func (s *MemoryStore) ResolveLabel(_ context.Context, kind, name, label string) (Ref, error) {
	if err := ValidateKind(kind); err != nil {
		return Ref{}, err
	}
	if err := ValidateName(name); err != nil {
		return Ref{}, err
	}
	if err := ValidateLabel(label); err != nil {
		return Ref{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ref, ok := s.labels[labelKey(kind, name, label)]
	if !ok {
		return Ref{}, fmt.Errorf("%w: label %s on %s/%s", ErrNotFound, label, kind, name)
	}
	return ref, nil
}

// DeleteLabel removes a label. It is primarily useful in tests and local
// tooling; deletion is deliberately not part of Store.
func (s *MemoryStore) DeleteLabel(kind, name, label string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.labels, labelKey(kind, name, label))
}
