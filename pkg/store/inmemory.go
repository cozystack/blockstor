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
	"maps"
	"sort"
	"sync"

	"github.com/cockroachdb/errors"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
)

// InMemory is the Phase 1 store: thread-safe, RAM-backed, lost on restart.
// Phase 2 introduces a CRD-backed store that satisfies the same interface.
type InMemory struct {
	nodes                  *inMemoryNodes
	storagePools           *inMemoryStoragePools
	resourceGroups         *inMemoryResourceGroups
	resourceDefinitions    *inMemoryResourceDefinitions
	resources              *inMemoryResources
	volumeDefinitions      *inMemoryVolumeDefinitions
	snapshots              *inMemorySnapshots
	physicalDevices        *inMemoryPhysicalDevices
	controllerProps        *inMemoryControllerProps
	storagePoolDefinitions *inMemoryStoragePoolDefinitions
	sharedSpaces           *inMemorySharedSpaces
	sharedVolumes          *inMemorySharedVolumes
	sharedLayers           *inMemorySharedLayers
	sharedRestores         *inMemorySharedRestores
}

// NewInMemory constructs an InMemory store with empty per-resource maps.
func NewInMemory() *InMemory {
	resources := &inMemoryResources{m: map[rKey]apiv1.Resource{}}
	rds := &inMemoryResourceDefinitions{m: map[string]apiv1.ResourceDefinition{}, replicas: resources}
	resources.rds = rds

	snapshots := &inMemorySnapshots{m: map[snapKey]apiv1.Snapshot{}, sharedLayers: map[snapKey][]SnapshotLayerRef{}}

	return &InMemory{
		nodes:                  &inMemoryNodes{m: map[string]apiv1.Node{}},
		storagePools:           &inMemoryStoragePools{m: map[spKey]apiv1.StoragePool{}},
		resourceGroups:         &inMemoryResourceGroups{m: map[string]apiv1.ResourceGroup{}},
		resourceDefinitions:    rds,
		resources:              resources,
		volumeDefinitions:      &inMemoryVolumeDefinitions{m: map[vdKey]apiv1.VolumeDefinition{}},
		snapshots:              snapshots,
		physicalDevices:        &inMemoryPhysicalDevices{m: map[string]apiv1.PhysicalDevice{}},
		controllerProps:        &inMemoryControllerProps{props: map[string]string{}},
		storagePoolDefinitions: &inMemoryStoragePoolDefinitions{m: map[string]StoragePoolDefinition{}},
		sharedSpaces:           &inMemorySharedSpaces{m: map[string]crdv1alpha1.SharedSpace{}},
		sharedVolumes:          &inMemorySharedVolumes{m: map[string]crdv1alpha1.SharedVolume{}},
		sharedLayers:           &inMemorySharedLayers{m: map[string]crdv1alpha1.SharedLayer{}},
		sharedRestores:         &inMemorySharedRestores{m: map[string]SharedRestoreState{}},
	}
}

// carryAnnotationsOnNil implements the store-wide Update/Patch
// annotation contract (Bug-021, pinned by storetest's
// UpdateAnnotationContract suites): a nil wire-side annotation map
// means "leave the stored annotations untouched", while a non-nil
// (including empty) map means "replace the user-annotation set with
// exactly this". The k8s backend gets this behaviour from
// mergeUserAnnotationsInto's early-return on nil; the in-memory
// store replaces rows wholesale, so the carry-over has to be
// explicit or the two backends diverge — which is how the
// rebalance-pending strip silently no-op'd in production while
// every InMemory-backed unit test stayed green.
func carryAnnotationsOnNil(next, prev map[string]string) map[string]string {
	if next == nil {
		return prev
	}

	return next
}

// Nodes returns the NodeStore view of this store.
func (s *InMemory) Nodes() NodeStore { return s.nodes }

// StoragePools returns the StoragePoolStore view of this store.
func (s *InMemory) StoragePools() StoragePoolStore { return s.storagePools }

// ResourceGroups returns the ResourceGroupStore view of this store.
func (s *InMemory) ResourceGroups() ResourceGroupStore { return s.resourceGroups }

// ResourceDefinitions returns the ResourceDefinitionStore view.
func (s *InMemory) ResourceDefinitions() ResourceDefinitionStore { return s.resourceDefinitions }

// Resources returns the ResourceStore view.
func (s *InMemory) Resources() ResourceStore { return s.resources }

// VolumeDefinitions returns the VolumeDefinitionStore view.
func (s *InMemory) VolumeDefinitions() VolumeDefinitionStore { return s.volumeDefinitions }

// Snapshots returns the SnapshotStore view.
func (s *InMemory) Snapshots() SnapshotStore { return s.snapshots }

// PhysicalDevices returns the PhysicalDeviceStore view.
func (s *InMemory) PhysicalDevices() PhysicalDeviceStore { return s.physicalDevices }

// ControllerProps returns the singleton controller-scope props bag.
func (s *InMemory) ControllerProps() ControllerPropsStore { return s.controllerProps }

// StoragePoolDefinitions returns the controller-scope storage pool
// definition registry.
func (s *InMemory) StoragePoolDefinitions() StoragePoolDefinitionStore {
	return s.storagePoolDefinitions
}

// inMemoryStoragePoolDefinitions is a thread-safe map of the
// controller-scope storage pool definition registry. The k8s store
// holds the same shape; both implementations are process-local for
// now (see ControllerPropsStore for the same compromise) — operators
// re-create definitions after a controller restart, and the props
// keep no persisted state downstream.
type inMemoryStoragePoolDefinitions struct {
	mu sync.RWMutex
	m  map[string]StoragePoolDefinition
}

// List returns every definition sorted by name. Deterministic order
// keeps tests stable and matches every other in-memory store.
func (s *inMemoryStoragePoolDefinitions) List(_ context.Context) ([]StoragePoolDefinition, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]StoragePoolDefinition, 0, len(s.m))
	for k := range s.m {
		out = append(out, copyStoragePoolDefinition(s.m[k]))
	}

	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })

	return out, nil
}

// Get returns the definition or ErrNotFound.
func (s *inMemoryStoragePoolDefinitions) Get(_ context.Context, name string) (StoragePoolDefinition, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	def, ok := s.m[naming.Key(name)]
	if !ok {
		return StoragePoolDefinition{}, errors.Wrapf(ErrNotFound, "storage pool definition %q", name)
	}

	return copyStoragePoolDefinition(def), nil
}

// Create inserts a new definition. Returns ErrAlreadyExists when the
// name is already taken — POST is CREATE-only, mutation lives behind
// PUT (mirrors Finding 1's fix for the StoragePool surface).
func (s *inMemoryStoragePoolDefinitions) Create(_ context.Context, def *StoragePoolDefinition) error {
	if def == nil {
		return errors.New("nil StoragePoolDefinition")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.m[naming.Key(def.Name)]; exists {
		return errors.Wrapf(ErrAlreadyExists, "storage pool definition %q", def.Name)
	}

	s.m[naming.Key(def.Name)] = copyStoragePoolDefinition(*def)

	return nil
}

// Update overwrites an existing definition. Returns ErrNotFound when
// the row is absent.
func (s *inMemoryStoragePoolDefinitions) Update(_ context.Context, def *StoragePoolDefinition) error {
	if def == nil {
		return errors.New("nil StoragePoolDefinition")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.m[naming.Key(def.Name)]; !exists {
		return errors.Wrapf(ErrNotFound, "storage pool definition %q", def.Name)
	}

	s.m[naming.Key(def.Name)] = copyStoragePoolDefinition(*def)

	return nil
}

// Delete removes the named definition. Returns ErrNotFound when
// absent — the REST handler folds that into the warn-band envelope.
func (s *inMemoryStoragePoolDefinitions) Delete(_ context.Context, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.m[naming.Key(name)]; !exists {
		return errors.Wrapf(ErrNotFound, "storage pool definition %q", name)
	}

	delete(s.m, naming.Key(name))

	return nil
}

// copyStoragePoolDefinition deep-copies the props map so callers can
// mutate the returned value without racing the store.
func copyStoragePoolDefinition(def StoragePoolDefinition) StoragePoolDefinition {
	out := StoragePoolDefinition{Name: def.Name}
	if def.Props != nil {
		out.Props = make(map[string]string, len(def.Props))
		maps.Copy(out.Props, def.Props)
	}

	return out
}

// inMemoryControllerProps is a single-row bag protected by an RWMutex.
// The k8s store will back the same shape with a singleton CRD; here we
// hold the map straight so unit tests can prime weights without touching
// any k8s plumbing.
type inMemoryControllerProps struct {
	mu    sync.RWMutex
	props map[string]string
}

// Get returns a defensive copy of the props map (never nil — callers
// can do `m[key]` directly).
func (s *inMemoryControllerProps) Get(_ context.Context) (map[string]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make(map[string]string, len(s.props))
	maps.Copy(out, s.props)

	return out, nil
}

// Set replaces the props map atomically. A nil input clears the bag.
func (s *inMemoryControllerProps) Set(_ context.Context, props map[string]string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	next := make(map[string]string, len(props))
	maps.Copy(next, props)

	s.props = next

	return nil
}

// PatchProps applies `mutate` to the live map under the write lock, so
// the read the mutation is based on and the write it produces cannot be
// separated by another writer.
func (s *inMemoryControllerProps) PatchProps(_ context.Context, mutate func(map[string]string) error) error {
	if mutate == nil {
		return errors.New("nil mutate")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	next := make(map[string]string, len(s.props))
	maps.Copy(next, s.props)

	err := mutate(next)
	if err != nil {
		return errors.Wrap(err, "patch controller props")
	}

	s.props = next

	return nil
}

type inMemoryNodes struct {
	mu sync.RWMutex
	m  map[string]apiv1.Node
}

// List returns all nodes sorted by name (deterministic order is part of the
// contract so callers and tests don't have to sort).
func (s *inMemoryNodes) List(_ context.Context) ([]apiv1.Node, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]apiv1.Node, 0, len(s.m))
	for k := range s.m {
		n := s.m[k]
		out = append(out, decorateInMemoryNode(&n))
	}

	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })

	return out, nil
}

// Get returns the named node or ErrNotFound. NetInterface defaults
// + upstream-LINSTOR capability fields are applied on read so the
// in-memory store mirrors the K8s backend's wire shape — both
// surfaces emit `satellite_port=3366` / `satellite_encryption_type=PLAIN`
// when the caller omitted them at Create time, plus the UUID /
// resource_layers / storage_providers / unsupported_* parity fields
// the CLI audit (row F2) required.
func (s *inMemoryNodes) Get(_ context.Context, name string) (apiv1.Node, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	n, ok := s.m[naming.Key(name)]
	if !ok {
		return apiv1.Node{}, errors.Wrapf(ErrNotFound, "node %q", name)
	}

	return decorateInMemoryNode(&n), nil
}

// GetUncached has nothing to bypass here: this store is the API server.
func (s *inMemoryNodes) GetUncached(ctx context.Context, name string) (apiv1.Node, error) {
	return s.Get(ctx, name)
}

// decorateInMemoryNode applies the wire-shape decoration both Get and
// List run on every read: NetInterface upstream defaults
// (port=3366 / type=PLAIN / first-iface IsActive=true) plus the F2
// capability synthesis (UUID, resource_layers, storage_providers,
// unsupported_*, props.NodeUname, props.CurStltConnName). Takes a
// pointer so the 184-byte Node struct isn't copied on the call;
// callers pass `&n` from a loop-local copy so the stored map value
// stays unmodified.
func decorateInMemoryNode(n *apiv1.Node) apiv1.Node {
	if len(n.NetInterfaces) > 0 {
		n.NetInterfaces = apiv1.DefaultNetInterfaceFields(n.Name, append([]apiv1.NetInterface(nil), n.NetInterfaces...))
	}

	apiv1.SynthesizeNodeCapabilities(n)

	return *n
}

// Create inserts a new node. Returns ErrAlreadyExists if the name is taken.
func (s *inMemoryNodes) Create(_ context.Context, n *apiv1.Node) error {
	if n == nil {
		return errors.New("nil Node")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.m[naming.Key(n.Name)]; exists {
		return errors.Wrapf(ErrAlreadyExists, "node %q", n.Name)
	}

	s.m[naming.Key(n.Name)] = *n

	return nil
}

// Update overwrites an existing node. Returns ErrNotFound if the node does
// not yet exist (this is not an upsert — callers must Create first).
func (s *inMemoryNodes) Update(_ context.Context, n *apiv1.Node) error {
	if n == nil {
		return errors.New("nil Node")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.m[naming.Key(n.Name)]; !exists {
		return errors.Wrapf(ErrNotFound, "node %q", n.Name)
	}

	s.m[naming.Key(n.Name)] = *n

	return nil
}

// PatchNetInterfaces runs `mutate` atomically against the live node
// entry under the write lock. The InMemory store has no
// resourceVersion surface, so lock-held single-shot mutate covers
// what `RetryOnConflict` does on the k8s backend. Disjoint
// concurrent NetInterface edits all converge.
func (s *inMemoryNodes) PatchNetInterfaces(_ context.Context, name string, mutate func([]apiv1.NetInterface) ([]apiv1.NetInterface, error)) error {
	if mutate == nil {
		return errors.New("nil mutate")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	node, ok := s.m[naming.Key(name)]
	if !ok {
		return errors.Wrapf(ErrNotFound, "node %q", name)
	}

	out, err := mutate(node.NetInterfaces)
	if err != nil {
		return errors.Wrapf(err, "patch NetInterfaces of node %q", name)
	}

	node.NetInterfaces = out
	s.m[naming.Key(name)] = node

	return nil
}

// PatchProps runs `mutate` atomically against the live node's Props
// map under the write lock. The map handed to `mutate` is the live
// reference, so in-place edits land directly; nil is initialised to
// an empty map first so callers can unconditionally write.
func (s *inMemoryNodes) PatchProps(_ context.Context, name string, mutate func(map[string]string) error) error {
	if mutate == nil {
		return errors.New("nil mutate")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	node, ok := s.m[naming.Key(name)]
	if !ok {
		return errors.Wrapf(ErrNotFound, "node %q", name)
	}

	// The mutator gets a copy, not the stored map: a mutator that edits
	// and then refuses must change nothing, and handing it the live map
	// makes the refusal only apparent.
	working := cloneForPatch(node)
	if working.Props == nil {
		working.Props = map[string]string{}
	}

	err := mutate(working.Props)
	if err != nil {
		return errors.Wrapf(err, "patch Props of node %q", name)
	}

	s.m[naming.Key(name)] = working

	return nil
}

// PatchNodeSpec runs `mutate` atomically against the live Node entry
// under the write lock. The InMemory store has no resourceVersion
// surface, so a lock-held single-shot mutate covers what
// RetryOnConflict does on the k8s backend. Bug 205 shim.
func (s *inMemoryNodes) PatchNodeSpec(_ context.Context, name string, mutate func(*apiv1.Node) error) error {
	if mutate == nil {
		return errors.New("nil mutate")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	node, ok := s.m[naming.Key(name)]
	if !ok {
		return errors.Wrapf(ErrNotFound, "node %q", name)
	}

	// A struct copy is shallow: the maps and slices in it still address
	// the stored object, so a mutator that fails partway would leave its
	// edits behind. Hand it a real copy instead.
	working := cloneForPatch(node)

	err := mutate(&working)
	if err != nil {
		return errors.Wrapf(err, "patch Node %q", name)
	}

	s.m[naming.Key(name)] = working

	return nil
}

// Delete removes a node by name. Returns ErrNotFound if absent.
func (s *inMemoryNodes) Delete(_ context.Context, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.m[naming.Key(name)]; !exists {
		return errors.Wrapf(ErrNotFound, "node %q", name)
	}

	delete(s.m, naming.Key(name))

	return nil
}

// SetConnectionStatus mutates only the ConnectionStatus field on the
// in-memory copy. Returns ErrNotFound if the node hasn't been
// Create'd yet.
func (s *inMemoryNodes) SetConnectionStatus(_ context.Context, name, status string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	node, ok := s.m[naming.Key(name)]
	if !ok {
		return errors.Wrapf(ErrNotFound, "node %q", name)
	}

	node.ConnectionStatus = status
	s.m[naming.Key(name)] = node

	return nil
}
