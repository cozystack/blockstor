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
	"sync"

	"k8s.io/apimachinery/pkg/api/equality"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/validate"
)

// SharedSpaceStore persists the SharedSpace objects (docs/shared-lun.md
// 4.1). They have no LINSTOR wire form, so the store hands out the CRD
// type itself.
type SharedSpaceStore interface {
	Get(ctx context.Context, id string) (crdv1alpha1.SharedSpace, error)
	// GetDirect reads the space from the API server, past any cache: for
	// a decision that releases a node's volumes (m2 of review r2).
	GetDirect(ctx context.Context, id string) (crdv1alpha1.SharedSpace, error)
	List(ctx context.Context) ([]crdv1alpha1.SharedSpace, error)
	// Create creates the object and then writes the status it carries.
	// ErrAlreadyExists when the id is taken: creating it is the claim of
	// 4.3.
	Create(ctx context.Context, space *crdv1alpha1.SharedSpace) error
	// PatchStatus applies mutate to the object's status.
	PatchStatus(ctx context.Context, id string, mutate func(*crdv1alpha1.SharedSpaceStatus)) error
	// MarkLost sets spec.lost (docs/storage-pool-lost.md 4.2). A space
	// that is lost already keeps its record.
	MarkLost(ctx context.Context, id string, lost *crdv1alpha1.StorageLost) error
}

// PoolProbes is implemented by the storage-pool stores that can ask a
// pool's satellite for a fresh probe of its backing
// (docs/storage-pool-lost.md 4.4).
type PoolProbes interface {
	// RequestPoolProbe sets the token of a probe request on the pool.
	RequestPoolProbe(ctx context.Context, node, pool, token string) error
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
	// DeleteUnchanged is Delete while the volume is still the object seen,
	// as a direct read returned it: ErrChanged when it was written since,
	// ErrNotFound when it is gone.
	DeleteUnchanged(ctx context.Context, seen *crdv1alpha1.SharedVolume) error
	// PatchStatus applies mutate to the object's status.
	PatchStatus(ctx context.Context, name string, mutate func(*crdv1alpha1.SharedVolumeStatus)) error
	// UpdateAttach writes the attach value decide returns for a fresh
	// copy of the volume, when decide reports a change; it retries decide
	// on a conflict. The write is checked against the rules of 6.1 the
	// CRD enforces in CEL. It returns the volume as written, or as read
	// when nothing changed. An error from decide is returned as is.
	UpdateAttach(ctx context.Context, name string, decide AttachDecision) (crdv1alpha1.SharedVolume, error)
	// ListDirect lists the volumes from the API server, past any cache:
	// for the reads of docs/shared-lun-snapshots.md S22.
	ListDirect(ctx context.Context) ([]crdv1alpha1.SharedVolume, error)
	// GetDirect reads the volume from the API server, past any cache.
	GetDirect(ctx context.Context, name string) (crdv1alpha1.SharedVolume, error)
	// UpdateChain writes the top, chain, merge and attach values decide
	// returns for a fresh copy of the volume, as UpdateAttach does, checked
	// against the rules of S3 and of 6.1 the CRD enforces in CEL.
	UpdateChain(ctx context.Context, name string, decide ChainDecision) (crdv1alpha1.SharedVolume, error)
}

// ChainWrite is what UpdateChain writes: the fields under the attach
// epoch, and the next top the controller asks for outside it (S31).
type ChainWrite struct {
	Top     *crdv1alpha1.SharedVolumeTop
	Chain   []crdv1alpha1.SharedChainEntry
	Merge   *crdv1alpha1.SharedVolumeMerge
	Attach  crdv1alpha1.SharedVolumeAttach
	NextTop *crdv1alpha1.SharedVolumeTop
	Cut     *crdv1alpha1.SharedVolumeCut
}

// ChainDecision is a write to the fields under the attach epoch: the new
// values and whether they differ from vol's.
type ChainDecision func(vol *crdv1alpha1.SharedVolume) (ChainWrite, bool, error)

// ChainOf returns the fields of vol that UpdateChain writes.
func ChainOf(vol *crdv1alpha1.SharedVolume) ChainWrite {
	return ChainWrite{
		Top: vol.Spec.Top, Chain: vol.Spec.Chain, Merge: vol.Spec.Merge, Attach: vol.Spec.Attach, NextTop: vol.Spec.NextTop,
		Cut: vol.Spec.Cut,
	}
}

// CheckChainWrite is the in-process copy of the CEL rules on a write of
// UpdateChain: the attach rules of 6.1 and the chain rules of S3. It
// returns vol with next applied.
func CheckChainWrite(vol *crdv1alpha1.SharedVolume, next *ChainWrite) (crdv1alpha1.SharedVolume, error) {
	out := *vol.DeepCopy()
	out.Spec.Top, out.Spec.Chain, out.Spec.Merge, out.Spec.Attach = next.Top, next.Chain, next.Merge, next.Attach
	out.Spec.NextTop, out.Spec.Cut = next.NextTop, next.Cut

	err := CheckAttachWrite(vol, &next.Attach)
	if err != nil {
		return out, err
	}

	err = validate.SharedVolumeChainChange(&vol.Spec, &out.Spec)
	if err != nil {
		return out, fmt.Errorf("%w: shared volume %s: %w", ErrSharedAttachRefused, vol.Name, err)
	}

	return out, nil
}

// ApplyAttach returns vol with the attach value next, checked against the
// rules the CRD enforces. A write that grants a writer under a new epoch
// also clears spec.top.pristine (docs/shared-lun-snapshots.md S9): no
// daemon opens a top that a snapshot would skip as empty.
func ApplyAttach(vol *crdv1alpha1.SharedVolume, next *crdv1alpha1.SharedVolumeAttach) (crdv1alpha1.SharedVolume, error) {
	out := *vol.DeepCopy()
	out.Spec.Attach = *next.DeepCopy()

	err := CheckAttachWrite(vol, next)
	if err != nil {
		return out, err
	}

	top := vol.Spec.Top
	if top == nil || !top.Pristine || next.WriterNode == "" || next.Epoch <= vol.Spec.Attach.Epoch {
		return out, nil
	}

	out.Spec.Top.Pristine = false

	err = validate.SharedVolumeChainChange(&vol.Spec, &out.Spec)
	if err != nil {
		return out, fmt.Errorf("%w: shared volume %s: %w", ErrSharedAttachRefused, vol.Name, err)
	}

	return out, nil
}

// AttachDecision is the write to SharedVolume.spec.attach a door makes:
// the new value and whether it differs from vol's.
type AttachDecision func(vol *crdv1alpha1.SharedVolume) (crdv1alpha1.SharedVolumeAttach, bool, error)

// ErrSharedAttachRefused wraps a write to spec.attach the rules of 6.1
// refuse.
var ErrSharedAttachRefused = errors.New("shared volume attach write refused")

// CheckAttachWrite is the in-process copy of the CEL transition rules.
func CheckAttachWrite(vol *crdv1alpha1.SharedVolume, next *crdv1alpha1.SharedVolumeAttach) error {
	err := validate.SharedVolumeAttachChange(vol.Spec.Format, &vol.Spec.Attach, next)
	if err != nil {
		return fmt.Errorf("%w: shared volume %s: %w", ErrSharedAttachRefused, vol.Name, err)
	}

	return nil
}

// SharedStore is implemented by the stores that hold shared-LUN objects.
// It is separate from Store so that the stores built for one test need
// not implement it.
type SharedStore interface {
	SharedSpaces() SharedSpaceStore
	SharedVolumes() SharedVolumeStore
	SharedLayers() SharedLayerStore
	SnapshotLayers() SnapshotLayerStore
	SharedRestores() SharedRestoreStore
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

// DefinitionSharedVolumes returns the shared volumes of definition; a
// store without shared objects has none.
func DefinitionSharedVolumes(ctx context.Context, st Store, definition string) ([]crdv1alpha1.SharedVolume, error) {
	shared, ok := st.(SharedStore)
	if !ok {
		return nil, nil
	}

	vols, err := shared.SharedVolumes().List(ctx)
	if err != nil {
		return nil, fmt.Errorf("list shared volumes: %w", err)
	}

	return slices.DeleteFunc(vols, func(vol crdv1alpha1.SharedVolume) bool {
		return !naming.Same(vol.Spec.ResourceDefinition, definition)
	}), nil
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

// ForgetSharedNode is `node lost` or the out-of-service taint in the
// shared spaces (9.2): in every space without a held reservation it
// overrules node at once, trusted as given. A space whose reservation is
// held is left to the controller's fence decision and the coordinator's
// preempt; ForgetSharedNodeIn follows once the preempt is verified (D45).
func ForgetSharedNode(ctx context.Context, st Store, node string) error {
	shared, ok := st.(SharedStore)
	if !ok {
		return nil
	}

	spaces, err := shared.SharedSpaces().List(ctx)
	if err != nil {
		return fmt.Errorf("list shared spaces: %w", err)
	}

	enforced := map[string]bool{}

	for i := range spaces {
		space := spaces[i]
		if !attach.Enforced(&space) {
			// A cached copy may lag a space that has just become
			// enforced; a release on it is decided on a direct read
			// (m2 of review r2).
			space, err = shared.SharedSpaces().GetDirect(ctx, space.Name)
			if errors.Is(err, ErrNotFound) {
				continue
			}

			if err != nil {
				return fmt.Errorf("read shared space %s: %w", spaces[i].Name, err)
			}
		}

		if attach.Enforced(&space) {
			enforced[space.Name] = true
		}
	}

	return forgetSharedNode(ctx, shared, node, func(spaceID string) bool { return !enforced[spaceID] })
}

// ForgetSharedNodeIn overrules node in one space: the write that acting
// on fence evidence is, once the coordinator verified the preempt of the
// node's key there (D45).
func ForgetSharedNodeIn(ctx context.Context, st Store, node, spaceID string) error {
	shared, ok := st.(SharedStore)
	if !ok {
		return nil
	}

	return forgetSharedNode(ctx, shared, node, func(id string) bool { return id == spaceID })
}

// forgetSharedNode clears node from coordinator.node of the spaces in and
// from creatingNode of their volumes, and moves it from attach.nodes and
// attach.releasing of their volumes to attach.fenced. From it on, the
// node's earlier role is overruled whatever happens to the evidence: when
// it comes back it finds itself fenced and kills what it still maps (D23).
func forgetSharedNode(ctx context.Context, shared SharedStore, node string, in func(spaceID string) bool) error {
	spaces, err := shared.SharedSpaces().List(ctx)
	if err != nil {
		return fmt.Errorf("list shared spaces: %w", err)
	}

	for i := range spaces {
		if !in(spaces[i].Name) || !naming.Same(spaces[i].Status.Coordinator.Node, node) {
			continue
		}

		err = shared.SharedSpaces().PatchStatus(ctx, spaces[i].Name, func(status *crdv1alpha1.SharedSpaceStatus) {
			if naming.Same(status.Coordinator.Node, node) {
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
		if !in(vols[i].Spec.SharedSpaceID) {
			continue
		}

		err = fenceAttachment(ctx, shared.SharedVolumes(), &vols[i], node)
		if err != nil {
			return err
		}

		if !naming.Same(vols[i].Status.CreatingNode, node) {
			continue
		}

		err = shared.SharedVolumes().PatchStatus(ctx, vols[i].Name, func(status *crdv1alpha1.SharedVolumeStatus) {
			if naming.Same(status.CreatingNode, node) {
				status.CreatingNode = ""
			}
		})
		if err != nil {
			return fmt.Errorf("clear the creator of %s: %w", vols[i].Name, err)
		}
	}

	return nil
}

// fenceAttachment moves node to attach.fenced of vol when it may map it.
func fenceAttachment(ctx context.Context, vols SharedVolumeStore, vol *crdv1alpha1.SharedVolume, node string) error {
	if !attach.InNodes(&vol.Spec.Attach, node) && !attach.Releasing(&vol.Spec.Attach, node) {
		return nil
	}

	_, err := vols.UpdateAttach(ctx, vol.Name, func(fresh *crdv1alpha1.SharedVolume) (crdv1alpha1.SharedVolumeAttach, bool, error) {
		change := attach.Fence(&fresh.Spec.Attach, node)

		return change.Attach, change.Changed, nil
	})
	if err != nil && !errors.Is(err, ErrNotFound) {
		return fmt.Errorf("fence %s on shared volume %s: %w", node, vol.Name, err)
	}

	return nil
}

// inMemorySharedSpaces and inMemorySharedVolumes back the in-memory store.
type inMemorySharedSpaces struct {
	mu sync.Mutex
	m  map[string]crdv1alpha1.SharedSpace
	// lag is what Get and List answer while the reads lag (LagSharedReads).
	lag map[string]crdv1alpha1.SharedSpace
}

func (s *inMemorySharedSpaces) Get(_ context.Context, spaceID string) (crdv1alpha1.SharedSpace, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return getCopy(cached(s.m, s.lag), spaceID, "shared space", (*crdv1alpha1.SharedSpace).DeepCopy)
}

// GetDirect implements SharedSpaceStore: it reads the live object.
func (s *inMemorySharedSpaces) GetDirect(_ context.Context, spaceID string) (crdv1alpha1.SharedSpace, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return getCopy(s.m, spaceID, "shared space", (*crdv1alpha1.SharedSpace).DeepCopy)
}

func (s *inMemorySharedSpaces) List(context.Context) ([]crdv1alpha1.SharedSpace, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return sortedCopies(cached(s.m, s.lag), (*crdv1alpha1.SharedSpace).DeepCopy), nil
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

func (s *inMemorySharedSpaces) MarkLost(_ context.Context, spaceID string, lost *crdv1alpha1.StorageLost) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	space, ok := s.m[spaceID]
	if !ok {
		return fmt.Errorf("%w: shared space %s", ErrNotFound, spaceID)
	}

	if space.Spec.Lost == nil {
		space.Spec.Lost = lost.DeepCopy()
		s.m[spaceID] = space
	}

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
	// lag is what Get and List answer while the reads lag (LagSharedReads).
	lag map[string]crdv1alpha1.SharedVolume
}

func (s *inMemorySharedVolumes) Get(_ context.Context, name string) (crdv1alpha1.SharedVolume, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return getCopy(cached(s.m, s.lag), name, "shared volume", (*crdv1alpha1.SharedVolume).DeepCopy)
}

func (s *inMemorySharedVolumes) List(context.Context) ([]crdv1alpha1.SharedVolume, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return sortedCopies(cached(s.m, s.lag), (*crdv1alpha1.SharedVolume).DeepCopy), nil
}

func (s *inMemorySharedVolumes) Create(_ context.Context, vol *crdv1alpha1.SharedVolume) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.m[vol.Name]; ok {
		return fmt.Errorf("shared volume %q: %w", vol.Name, ErrAlreadyExists)
	}

	// The rules the CRD's CEL holds on a create (S3).
	err := validate.SharedVolumeChain(&vol.Spec)
	if err != nil {
		return fmt.Errorf("shared volume %q: %w", vol.Name, err)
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

// DeleteUnchanged removes the volume while its spec, labels and UID are
// still those of seen: the in-memory store keeps no resource version.
func (s *inMemorySharedVolumes) DeleteUnchanged(_ context.Context, seen *crdv1alpha1.SharedVolume) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	vol, ok := s.m[seen.Name]
	if !ok {
		return fmt.Errorf("shared volume %q: %w", seen.Name, ErrNotFound)
	}

	if vol.UID != seen.UID || !equality.Semantic.DeepEqual(vol.Spec, seen.Spec) ||
		!equality.Semantic.DeepEqual(vol.Labels, seen.Labels) {
		return fmt.Errorf("shared volume %q: %w", seen.Name, ErrChanged)
	}

	delete(s.m, seen.Name)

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

func (s *inMemorySharedVolumes) UpdateAttach(_ context.Context, name string, decide AttachDecision) (crdv1alpha1.SharedVolume, error) {
	return s.update(name, func(vol *crdv1alpha1.SharedVolume) (crdv1alpha1.SharedVolume, bool, error) {
		next, changed, err := decide(vol.DeepCopy())
		if err != nil || !changed {
			return *vol, false, err
		}

		written, err := ApplyAttach(vol, &next)

		return written, true, err
	})
}

// ListDirect implements SharedVolumeStore: it lists the live objects.
func (s *inMemorySharedVolumes) ListDirect(context.Context) ([]crdv1alpha1.SharedVolume, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return sortedCopies(s.m, (*crdv1alpha1.SharedVolume).DeepCopy), nil
}

// GetDirect implements SharedVolumeStore: it reads the live object.
func (s *inMemorySharedVolumes) GetDirect(_ context.Context, name string) (crdv1alpha1.SharedVolume, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return getCopy(s.m, name, "shared volume", (*crdv1alpha1.SharedVolume).DeepCopy)
}

func (s *inMemorySharedVolumes) UpdateChain(_ context.Context, name string, decide ChainDecision) (crdv1alpha1.SharedVolume, error) {
	return s.update(name, func(vol *crdv1alpha1.SharedVolume) (crdv1alpha1.SharedVolume, bool, error) {
		next, changed, err := decide(vol.DeepCopy())
		if err != nil || !changed {
			return *vol, false, err
		}

		written, err := CheckChainWrite(vol, &next)

		return written, true, err
	})
}

// update applies write to the stored copy of name under the lock: write
// returns the volume to store and whether to store it.
func (s *inMemorySharedVolumes) update(name string,
	write func(*crdv1alpha1.SharedVolume) (crdv1alpha1.SharedVolume, bool, error),
) (crdv1alpha1.SharedVolume, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	vol, ok := s.m[name]
	if !ok {
		return crdv1alpha1.SharedVolume{}, fmt.Errorf("shared volume %q: %w", name, ErrNotFound)
	}

	written, changed, err := write(vol.DeepCopy())
	if err != nil || !changed {
		return *vol.DeepCopy(), err
	}

	s.m[name] = written

	return *written.DeepCopy(), nil
}

// SharedSpaces implements SharedStore.
func (s *InMemory) SharedSpaces() SharedSpaceStore { return s.sharedSpaces }

// SharedVolumes implements SharedStore.
func (s *InMemory) SharedVolumes() SharedVolumeStore { return s.sharedVolumes }
