// SPDX-License-Identifier: Apache-2.0

/*
Copyright 2026 Cozystack contributors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/validate"
)

// SharedLayerStore persists the SharedLayer objects and the layers a
// Snapshot names (docs/shared-lun-snapshots.md 4.1). They have no LINSTOR
// wire form, so the store hands out the CRD types.
type SharedLayerStore interface {
	Get(ctx context.Context, name string) (crdv1alpha1.SharedLayer, error)
	// GetDirect reads the layer from the API server, past any cache: the
	// reads of S22 decide on it.
	GetDirect(ctx context.Context, name string) (crdv1alpha1.SharedLayer, error)
	List(ctx context.Context) ([]crdv1alpha1.SharedLayer, error)
	// ListDirect lists the layers from the API server.
	ListDirect(ctx context.Context) ([]crdv1alpha1.SharedLayer, error)
	// Create is ErrAlreadyExists when the name is taken.
	Create(ctx context.Context, layer *crdv1alpha1.SharedLayer) error
	// Update applies mutate to a fresh copy of the layer's spec and writes
	// it when mutate reports a change, under the resourceVersion it read,
	// retrying mutate on a conflict: the compare-and-swap of S25. The
	// write is checked against the CEL rules. An error from mutate is
	// returned as is.
	Update(ctx context.Context, name string, mutate LayerMutation) (crdv1alpha1.SharedLayer, error)
	// PatchStatus applies mutate to the object's status.
	PatchStatus(ctx context.Context, name string, mutate func(*crdv1alpha1.SharedLayerStatus)) error
	// Delete asks for the layer's deletion; its LV goes once the
	// coordinator has removed it. ErrNotFound when it is gone.
	Delete(ctx context.Context, name string) error
}

// SnapshotLayerStore persists the layers a Snapshot of shared qcow2
// volumes names (Snapshot.spec.sharedLayers).
type SnapshotLayerStore interface {
	// List lists the layers every Snapshot names.
	List(ctx context.Context) ([]SnapshotLayerRef, error)
	// ListDirect lists them from the API server (S22).
	ListDirect(ctx context.Context) ([]SnapshotLayerRef, error)
	// Set writes the layers a Snapshot names. ErrNotFound when the
	// snapshot is gone.
	Set(ctx context.Context, definition, snapshot string, layers []crdv1alpha1.SnapshotSharedLayer) error
}

// LayerMutation changes a SharedLayer's spec and reports whether it did.
type LayerMutation func(layer *crdv1alpha1.SharedLayer) (bool, error)

// SnapshotLayerRef is one layer a Snapshot names.
type SnapshotLayerRef struct {
	Definition   string
	Snapshot     string
	VolumeNumber int32
	Layer        string
}

// ErrSharedLayerRefused wraps a write to a SharedLayer's spec the CEL
// rules refuse.
var ErrSharedLayerRefused = errors.New("shared layer write refused")

// CheckLayerWrite is the in-process copy of the CEL rules on a SharedLayer
// spec write.
func CheckLayerWrite(old, next *crdv1alpha1.SharedLayer) error {
	err := validate.SharedLayerChange(&old.Spec, &next.Spec)
	if err != nil {
		return fmt.Errorf("%w: shared layer %s: %w", ErrSharedLayerRefused, old.Name, err)
	}

	return nil
}

type inMemorySharedLayers struct {
	mu sync.Mutex
	m  map[string]crdv1alpha1.SharedLayer
}

// inMemorySnapshotLayers keeps the refs in the snapshot store, so they go
// with the snapshot as they do with the Snapshot object in the k8s store.
type inMemorySnapshotLayers struct{ snaps *inMemorySnapshots }

func (s *inMemorySharedLayers) Get(_ context.Context, name string) (crdv1alpha1.SharedLayer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	layer, ok := s.m[name]
	if !ok {
		return crdv1alpha1.SharedLayer{}, fmt.Errorf("shared layer %q: %w", name, ErrNotFound)
	}

	return *layer.DeepCopy(), nil
}

// GetDirect implements SharedLayerStore; the in-memory store has no cache.
func (s *inMemorySharedLayers) GetDirect(ctx context.Context, name string) (crdv1alpha1.SharedLayer, error) {
	return s.Get(ctx, name)
}

func (s *inMemorySharedLayers) List(context.Context) ([]crdv1alpha1.SharedLayer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return sortedCopies(s.m, (*crdv1alpha1.SharedLayer).DeepCopy), nil
}

// ListDirect implements SharedLayerStore; the in-memory store has no
// cache.
func (s *inMemorySharedLayers) ListDirect(ctx context.Context) ([]crdv1alpha1.SharedLayer, error) {
	return s.List(ctx)
}

func (s *inMemorySharedLayers) Create(_ context.Context, layer *crdv1alpha1.SharedLayer) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.m[layer.Name]; ok {
		return fmt.Errorf("shared layer %q: %w", layer.Name, ErrAlreadyExists)
	}

	s.m[layer.Name] = *layer.DeepCopy()

	return nil
}

func (s *inMemorySharedLayers) Update(_ context.Context, name string, mutate LayerMutation) (crdv1alpha1.SharedLayer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	layer, ok := s.m[name]
	if !ok {
		return crdv1alpha1.SharedLayer{}, fmt.Errorf("shared layer %q: %w", name, ErrNotFound)
	}

	next := *layer.DeepCopy()

	changed, err := mutate(&next)
	if err != nil || !changed {
		return *layer.DeepCopy(), err
	}

	err = CheckLayerWrite(&layer, &next)
	if err != nil {
		return *layer.DeepCopy(), err
	}

	next.Status = layer.Status
	s.m[name] = next

	return *next.DeepCopy(), nil
}

func (s *inMemorySharedLayers) PatchStatus(_ context.Context, name string, mutate func(*crdv1alpha1.SharedLayerStatus)) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	layer, ok := s.m[name]
	if !ok {
		return fmt.Errorf("shared layer %q: %w", name, ErrNotFound)
	}

	mutate(&layer.Status)
	s.m[name] = layer

	return nil
}

// Delete removes the layer at once: the in-memory store has no
// coordinator to hold it by a finalizer.
func (s *inMemorySharedLayers) Delete(_ context.Context, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.m[name]; !ok {
		return fmt.Errorf("shared layer %q: %w", name, ErrNotFound)
	}

	delete(s.m, name)

	return nil
}

func (s *inMemorySnapshotLayers) List(context.Context) ([]SnapshotLayerRef, error) {
	s.snaps.mu.RLock()
	defer s.snaps.mu.RUnlock()

	var out []SnapshotLayerRef

	for _, refs := range s.snaps.sharedLayers {
		out = append(out, refs...)
	}

	slices.SortFunc(out, func(a, b SnapshotLayerRef) int {
		return strings.Compare(a.Definition+"/"+a.Snapshot+"/"+a.Layer, b.Definition+"/"+b.Snapshot+"/"+b.Layer)
	})

	return out, nil
}

// ListDirect implements SnapshotLayerStore; the in-memory store has no
// cache.
func (s *inMemorySnapshotLayers) ListDirect(ctx context.Context) ([]SnapshotLayerRef, error) {
	return s.List(ctx)
}

func (s *inMemorySnapshotLayers) Set(
	_ context.Context, definition, snapshot string, layers []crdv1alpha1.SnapshotSharedLayer,
) error {
	s.snaps.mu.Lock()
	defer s.snaps.mu.Unlock()

	key := snapshotKey(definition, snapshot)
	if _, ok := s.snaps.m[key]; !ok {
		return fmt.Errorf("snapshot %q of %q: %w", snapshot, definition, ErrNotFound)
	}

	refs := make([]SnapshotLayerRef, 0, len(layers))
	for _, l := range layers {
		refs = append(refs, SnapshotLayerRef{
			Definition: definition, Snapshot: snapshot, VolumeNumber: l.VolumeNumber, Layer: l.Layer,
		})
	}

	s.snaps.sharedLayers[key] = refs

	return nil
}

// SharedLayers implements SharedStore.
func (s *InMemory) SharedLayers() SharedLayerStore { return s.sharedLayers }

// SnapshotLayers implements SharedStore.
func (s *InMemory) SnapshotLayers() SnapshotLayerStore {
	return &inMemorySnapshotLayers{snaps: s.snapshots}
}
