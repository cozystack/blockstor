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
	"crypto/rand"
	"maps"
	"sort"
	"sync"

	"github.com/cockroachdb/errors"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
)

// snapKey is the in-memory snapshot index's key: the name the Kubernetes
// store gives the snapshot's CR, so the two stores tell snapshots apart
// alike. When the joined name falls outside RFC 1123 the key hashes it whole,
// spelling of the definition included.
type snapKey string

func snapshotKey(rd, snap string) snapKey { return snapKey(naming.Key(rd + "." + snap)) }

type inMemorySnapshots struct {
	mu sync.RWMutex
	m  map[snapKey]apiv1.Snapshot
	// sharedLayers are the layers a snapshot of a shared qcow2 volume
	// names (SharedLayerStore.SetSnapshotLayers); they go with the
	// snapshot, as they are part of the Snapshot object in the k8s store.
	sharedLayers map[snapKey][]SnapshotLayerRef
	// lagSharedLayers is what SnapshotLayers().List answers while the
	// reads lag (LagSharedReads).
	lagSharedLayers map[snapKey][]SnapshotLayerRef
}

func (s *inMemorySnapshots) List(_ context.Context) ([]apiv1.Snapshot, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]apiv1.Snapshot, 0, len(s.m))
	for k := range s.m {
		out = append(out, s.m[k])
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].ResourceName != out[j].ResourceName {
			return out[i].ResourceName < out[j].ResourceName
		}

		return out[i].Name < out[j].Name
	})

	return out, nil
}

func (s *inMemorySnapshots) ListByDefinition(_ context.Context, rdName string) ([]apiv1.Snapshot, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]apiv1.Snapshot, 0)

	for k := range s.m {
		if naming.Key(s.m[k].ResourceName) == naming.Key(rdName) {
			out = append(out, s.m[k])
		}
	}

	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })

	return out, nil
}

// ListByDefinitionUncached has nothing to bypass here: this store is the API
// server.
func (s *inMemorySnapshots) ListByDefinitionUncached(ctx context.Context, rdName string) ([]apiv1.Snapshot, error) {
	return s.ListByDefinition(ctx, rdName)
}

func (s *inMemorySnapshots) Get(_ context.Context, rdName, snapName string) (apiv1.Snapshot, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	snap, ok := s.m[snapshotKey(rdName, snapName)]
	if !ok {
		return apiv1.Snapshot{}, errors.Wrapf(ErrNotFound, "snapshot %q on resource definition %q", snapName, rdName)
	}

	return snap, nil
}

func (s *inMemorySnapshots) Create(_ context.Context, snap *apiv1.Snapshot) error {
	if snap == nil {
		return errors.New("nil Snapshot")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	key := snapshotKey(snap.ResourceName, snap.Name)
	if _, exists := s.m[key]; exists {
		return errors.Wrapf(ErrAlreadyExists, "snapshot %q on resource definition %q", snap.Name, snap.ResourceName)
	}

	// The identity the API server gives a CR, answered as the snapshot's
	// UUID by every read, as the k8s store answers its UID.
	snap.UUID = rand.Text()
	s.m[key] = *snap

	return nil
}

func (s *inMemorySnapshots) Update(_ context.Context, snap *apiv1.Snapshot) error {
	if snap == nil {
		return errors.New("nil Snapshot")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	key := snapshotKey(snap.ResourceName, snap.Name)

	prev, exists := s.m[key]
	if !exists {
		return errors.Wrapf(ErrNotFound, "snapshot %q on resource definition %q", snap.Name, snap.ResourceName)
	}

	next := *snap
	// The identity is the store's, kept across updates as the API server
	// keeps a CR's UID.
	next.UUID = prev.UUID
	// Bug-021: nil wire annotations = "untouched"; empty = "clear".
	// Mirrors the k8s store's mergeUserAnnotationsInto contract.
	next.Annotations = carryAnnotationsOnNil(next.Annotations, prev.Annotations)
	s.m[key] = next

	return nil
}

// PatchSnapshotProps runs mutate under the store's lock, so no other writer
// can come between the read it decides on and the write.
func (s *inMemorySnapshots) PatchSnapshotProps(
	_ context.Context, rdName, snapName string, mutate func(map[string]string) error,
) error {
	_, err := s.patchProps(rdName, snapName, nil, mutate)

	return err
}

// PatchOwnedSnapshotProps is PatchSnapshotProps with the owner checked under
// the same lock.
func (s *inMemorySnapshots) PatchOwnedSnapshotProps(
	_ context.Context, rdName, snapName string, owner SnapshotOwner, mutate func(map[string]string) error,
) (string, error) {
	return s.patchProps(rdName, snapName, &owner, mutate)
}

// DeleteOwned is Delete of the snapshot owner names; the lock makes the
// check and the delete one.
func (s *inMemorySnapshots) DeleteOwned(_ context.Context, rdName, snapName string, owner SnapshotOwner) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := snapshotKey(rdName, snapName)

	snap, exists := s.m[key]
	if !exists {
		return errors.Wrapf(ErrNotFound, "snapshot %q on resource definition %q", snapName, rdName)
	}

	if !owner.Owns(snap.UUID, snap.GroupID) {
		return errors.Wrapf(ErrNotOwned, "snapshot %q on resource definition %q", snapName, rdName)
	}

	delete(s.m, key)
	delete(s.sharedLayers, key)

	return nil
}

func (s *inMemorySnapshots) Delete(_ context.Context, rdName, snapName string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := snapshotKey(rdName, snapName)
	if _, exists := s.m[key]; !exists {
		return errors.Wrapf(ErrNotFound, "snapshot %q on resource definition %q", snapName, rdName)
	}

	delete(s.m, key)
	delete(s.sharedLayers, key)

	return nil
}

func (s *inMemorySnapshots) patchProps(
	rdName, snapName string, owner *SnapshotOwner, mutate func(map[string]string) error,
) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := snapshotKey(rdName, snapName)

	snap, ok := s.m[key]
	if !ok {
		return "", errors.Wrapf(ErrNotFound, "snapshot %q on resource definition %q", snapName, rdName)
	}

	if owner != nil && !owner.Owns(snap.UUID, snap.GroupID) {
		return "", errors.Wrapf(ErrNotOwned, "snapshot %q on resource definition %q", snapName, rdName)
	}

	props := maps.Clone(snap.Props)
	if props == nil {
		props = map[string]string{}
	}

	err := mutate(props)
	if err != nil {
		return "", err
	}

	// Empty props read back as none, the way the API server drops an empty
	// map.
	if len(props) == 0 {
		props = nil
	}

	snap.Props = props
	s.m[key] = snap

	return snap.UUID, nil
}
