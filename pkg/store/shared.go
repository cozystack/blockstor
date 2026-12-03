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
	"maps"
	"slices"
	"strings"
	"sync"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
)

// SharedSpaceStore persists the SharedSpace objects (docs/shared-lun.md
// 4.1). They have no LINSTOR wire form, so the store hands out the CRD
// type itself.
type SharedSpaceStore interface {
	Get(ctx context.Context, id string) (crdv1alpha1.SharedSpace, error)
	List(ctx context.Context) ([]crdv1alpha1.SharedSpace, error)
	// Create creates the object and then writes the status it carries.
	// ErrAlreadyExists when the id is taken: creating it is the claim of
	// 4.3.
	Create(ctx context.Context, space *crdv1alpha1.SharedSpace) error
	// PatchStatus applies mutate to the object's status.
	PatchStatus(ctx context.Context, id string, mutate func(*crdv1alpha1.SharedSpaceStatus)) error
}

// SharedVolumeStore persists the SharedVolume objects (5.3).
type SharedVolumeStore interface {
	Get(ctx context.Context, name string) (crdv1alpha1.SharedVolume, error)
	List(ctx context.Context) ([]crdv1alpha1.SharedVolume, error)
	// Create is ErrAlreadyExists when the name is taken.
	Create(ctx context.Context, vol *crdv1alpha1.SharedVolume) error
	// Delete asks for the volume's deletion; its LV goes once the
	// coordinator has removed it. ErrNotFound when it is gone.
	Delete(ctx context.Context, name string) error
	// PatchStatus applies mutate to the object's status.
	PatchStatus(ctx context.Context, name string, mutate func(*crdv1alpha1.SharedVolumeStatus)) error
}

// SharedStore is implemented by the stores that hold shared-LUN objects.
// It is separate from Store so that the stores built for one test need
// not implement it.
type SharedStore interface {
	SharedSpaces() SharedSpaceStore
	SharedVolumes() SharedVolumeStore
}

// SharedVolumeName is the object name of a definition's volume:
// naming.Key of the definition and the volume number (5.3).
func SharedVolumeName(definition string, volumeNumber int32) string {
	return fmt.Sprintf("%s-%05d", naming.Key(definition), volumeNumber)
}

// DeleteSharedVolumes deletes the SharedVolumes of definition, or only the
// one of volumeNumber when it is not negative. It is called by the deletes
// of D12 that mean "the data goes": the definition's deletion, a volume
// definition's deletion, and an explicit delete of the last replica. The
// node-lost cascade and eviction do not call it. A store without shared
// objects has nothing to delete.
func DeleteSharedVolumes(ctx context.Context, st Store, definition string, volumeNumber int32) error {
	shared, ok := st.(SharedStore)
	if !ok {
		return nil
	}

	vols, err := shared.SharedVolumes().List(ctx)
	if err != nil {
		return fmt.Errorf("list shared volumes: %w", err)
	}

	for i := range vols {
		vol := &vols[i]
		if !naming.Same(vol.Spec.ResourceDefinition, definition) || (volumeNumber >= 0 && vol.Spec.VolumeNumber != volumeNumber) {
			continue
		}

		err = shared.SharedVolumes().Delete(ctx, vol.Name)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return fmt.Errorf("delete shared volume %s: %w", vol.Name, err)
		}
	}

	return nil
}

// DeleteSharedVolumesWithLastReplica is the explicit delete of a replica
// (D12): once no replica of the definition is left that is not being
// deleted, the definition's volumes go too, as `resource delete` of the
// last replica means in LINSTOR.
func DeleteSharedVolumesWithLastReplica(ctx context.Context, st Store, definition string) error {
	if _, ok := st.(SharedStore); !ok {
		return nil
	}

	replicas, err := st.Resources().ListByDefinition(ctx, definition)
	if err != nil {
		return fmt.Errorf("list replicas of %s: %w", definition, err)
	}

	for i := range replicas {
		if !slices.Contains(replicas[i].Flags, apiv1.ResourceFlagDelete) {
			return nil
		}
	}

	return DeleteSharedVolumes(ctx, st, definition, -1)
}

// ForgetSharedNode clears node from coordinator.node of every space and
// from creatingNode of every volume: the write that acting on fence
// evidence is (9.2). From it on, the node's earlier role is overruled
// whatever happens to the evidence.
func ForgetSharedNode(ctx context.Context, st Store, node string) error {
	shared, ok := st.(SharedStore)
	if !ok {
		return nil
	}

	spaces, err := shared.SharedSpaces().List(ctx)
	if err != nil {
		return fmt.Errorf("list shared spaces: %w", err)
	}

	for i := range spaces {
		if !strings.EqualFold(spaces[i].Status.Coordinator.Node, node) {
			continue
		}

		err = shared.SharedSpaces().PatchStatus(ctx, spaces[i].Name, func(status *crdv1alpha1.SharedSpaceStatus) {
			if strings.EqualFold(status.Coordinator.Node, node) {
				status.Coordinator = crdv1alpha1.SharedSpaceCoordinator{}
			}
		})
		if err != nil {
			return fmt.Errorf("clear the coordinator of %s: %w", spaces[i].Name, err)
		}
	}

	vols, err := shared.SharedVolumes().List(ctx)
	if err != nil {
		return fmt.Errorf("list shared volumes: %w", err)
	}

	for i := range vols {
		if !strings.EqualFold(vols[i].Status.CreatingNode, node) {
			continue
		}

		err = shared.SharedVolumes().PatchStatus(ctx, vols[i].Name, func(status *crdv1alpha1.SharedVolumeStatus) {
			if strings.EqualFold(status.CreatingNode, node) {
				status.CreatingNode = ""
			}
		})
		if err != nil {
			return fmt.Errorf("clear the creator of %s: %w", vols[i].Name, err)
		}
	}

	return nil
}

// inMemorySharedSpaces and inMemorySharedVolumes back the in-memory store.
type inMemorySharedSpaces struct {
	mu sync.Mutex
	m  map[string]crdv1alpha1.SharedSpace
}

func (s *inMemorySharedSpaces) Get(_ context.Context, spaceID string) (crdv1alpha1.SharedSpace, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	space, ok := s.m[spaceID]
	if !ok {
		return crdv1alpha1.SharedSpace{}, fmt.Errorf("shared space %q: %w", spaceID, ErrNotFound)
	}

	return *space.DeepCopy(), nil
}

func (s *inMemorySharedSpaces) List(context.Context) ([]crdv1alpha1.SharedSpace, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return sortedCopies(s.m, (*crdv1alpha1.SharedSpace).DeepCopy), nil
}

func (s *inMemorySharedSpaces) Create(_ context.Context, space *crdv1alpha1.SharedSpace) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.m[space.Name]; ok {
		return fmt.Errorf("shared space %q: %w", space.Name, ErrAlreadyExists)
	}

	s.m[space.Name] = *space.DeepCopy()

	return nil
}

func (s *inMemorySharedSpaces) PatchStatus(_ context.Context, spaceID string, mutate func(*crdv1alpha1.SharedSpaceStatus)) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	space, ok := s.m[spaceID]
	if !ok {
		return fmt.Errorf("shared space %q: %w", spaceID, ErrNotFound)
	}

	mutate(&space.Status)
	s.m[spaceID] = space

	return nil
}

type inMemorySharedVolumes struct {
	mu sync.Mutex
	m  map[string]crdv1alpha1.SharedVolume
}

func (s *inMemorySharedVolumes) Get(_ context.Context, name string) (crdv1alpha1.SharedVolume, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	vol, ok := s.m[name]
	if !ok {
		return crdv1alpha1.SharedVolume{}, fmt.Errorf("shared volume %q: %w", name, ErrNotFound)
	}

	return *vol.DeepCopy(), nil
}

func (s *inMemorySharedVolumes) List(context.Context) ([]crdv1alpha1.SharedVolume, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return sortedCopies(s.m, (*crdv1alpha1.SharedVolume).DeepCopy), nil
}

func (s *inMemorySharedVolumes) Create(_ context.Context, vol *crdv1alpha1.SharedVolume) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.m[vol.Name]; ok {
		return fmt.Errorf("shared volume %q: %w", vol.Name, ErrAlreadyExists)
	}

	s.m[vol.Name] = *vol.DeepCopy()

	return nil
}

// Delete removes the volume at once: the in-memory store has no
// coordinator to hold it by a finalizer.
func (s *inMemorySharedVolumes) Delete(_ context.Context, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.m[name]; !ok {
		return fmt.Errorf("shared volume %q: %w", name, ErrNotFound)
	}

	delete(s.m, name)

	return nil
}

// sortedCopies returns deep copies of the map's values, by key.
func sortedCopies[T any](m map[string]T, deepCopy func(*T) *T) []T {
	keys := slices.Sorted(maps.Keys(m))
	out := make([]T, 0, len(keys))

	for _, key := range keys {
		value := m[key]
		out = append(out, *deepCopy(&value))
	}

	return out
}

func (s *inMemorySharedVolumes) PatchStatus(_ context.Context, name string, mutate func(*crdv1alpha1.SharedVolumeStatus)) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	vol, ok := s.m[name]
	if !ok {
		return fmt.Errorf("shared volume %q: %w", name, ErrNotFound)
	}

	mutate(&vol.Status)
	s.m[name] = vol

	return nil
}

// SharedSpaces implements SharedStore.
func (s *InMemory) SharedSpaces() SharedSpaceStore { return s.sharedSpaces }

// SharedVolumes implements SharedStore.
func (s *InMemory) SharedVolumes() SharedVolumeStore { return s.sharedVolumes }
