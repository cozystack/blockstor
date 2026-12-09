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

package store_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// removingSpaces shows the space as deleted (its deletion timestamp set)
// once removed is set, as the controller's removal of D61 does.
type removingSpaces struct {
	store.SharedSpaceStore

	removed *atomic.Bool
}

func (s removingSpaces) Get(ctx context.Context, id string) (crdv1alpha1.SharedSpace, error) {
	return s.mark(s.SharedSpaceStore.Get(ctx, id))
}

func (s removingSpaces) GetDirect(ctx context.Context, id string) (crdv1alpha1.SharedSpace, error) {
	return s.mark(s.SharedSpaceStore.GetDirect(ctx, id))
}

func (s removingSpaces) List(ctx context.Context) ([]crdv1alpha1.SharedSpace, error) {
	list, err := s.SharedSpaceStore.List(ctx)
	if err != nil {
		return nil, fmt.Errorf("list: %w", err)
	}

	for i := range list {
		list[i], _ = s.mark(list[i], nil)
	}

	return list, nil
}

func (s removingSpaces) mark(space crdv1alpha1.SharedSpace, err error) (crdv1alpha1.SharedSpace, error) {
	if err == nil && s.removed.Load() {
		now := metav1.NewTime(time.Now())
		space.DeletionTimestamp = &now
	}

	return space, err
}

// racingPools sets removed right after a pool is created: the controller
// removed the space between the door's read and its pool.
type racingPools struct {
	store.StoragePoolStore

	removed *atomic.Bool
	race    bool
}

func (p racingPools) Create(ctx context.Context, pool *apiv1.StoragePool) error {
	err := p.StoragePoolStore.Create(ctx, pool)
	if err != nil {
		return fmt.Errorf("create: %w", err)
	}

	if p.race {
		p.removed.Store(true)
	}

	return nil
}

type removingStore struct {
	*store.InMemory

	removed *atomic.Bool
	race    bool
}

func (s removingStore) SharedSpaces() store.SharedSpaceStore {
	return removingSpaces{SharedSpaceStore: s.InMemory.SharedSpaces(), removed: s.removed}
}

func (s removingStore) StoragePools() store.StoragePoolStore {
	return racingPools{StoragePoolStore: s.InMemory.StoragePools(), removed: s.removed, race: s.race}
}

func newRemovingStore(t *testing.T, removed, race bool) (removingStore, *apiv1.Node, *apiv1.StoragePool) {
	t.Helper()

	mem := store.NewInMemory()
	node := &apiv1.Node{Name: "node-a", ServedProviders: []string{apiv1.StoragePoolKindSharedLVM}}

	err := mem.Nodes().Create(t.Context(), node)
	if err == nil {
		err = mem.SharedSpaces().Create(t.Context(), &crdv1alpha1.SharedSpace{
			ObjectMeta: metav1.ObjectMeta{Name: "san-a"}, Spec: crdv1alpha1.SharedSpaceSpec{VGName: "san_a"},
		})
	}

	if err != nil {
		t.Fatal(err)
	}

	flag := &atomic.Bool{}
	flag.Store(removed)

	pool := &apiv1.StoragePool{
		NodeName: "node-a", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM,
		SharedSpaceID: "san-a", Props: map[string]string{"StorDriver/LvmVg": "san_a"},
	}

	return removingStore{InMemory: mem, removed: flag, race: race}, node, pool
}

// D61: `sp create` on a space being removed is refused before anything is
// written, and a new space on its volume group is refused too.
func TestRegisterSharedPoolRefusesARemovedSpace(t *testing.T) {
	t.Parallel()

	st, node, pool := newRemovingStore(t, true, false)

	err := store.RegisterSharedPool(t.Context(), st, node, pool, nil)
	if !errors.Is(err, store.ErrSharedSpaceRemoving) {
		t.Fatalf("want ErrSharedSpaceRemoving, got %v", err)
	}

	pools, _ := st.InMemory.StoragePools().List(t.Context())
	if len(pools) != 0 {
		t.Fatalf("a refused pool was written: %+v", pools)
	}

	other := *pool
	other.SharedSpaceID = "san-b"

	err = store.RegisterSharedPool(t.Context(), st, node, &other, nil)
	if !errors.Is(err, store.ErrSharedSpaceRemoving) {
		t.Fatalf("a new space on the volume group of one being removed: want ErrSharedSpaceRemoving, got %v", err)
	}

	spaces, _ := st.InMemory.SharedSpaces().List(t.Context())
	if slices.ContainsFunc(spaces, func(s crdv1alpha1.SharedSpace) bool { return s.Name == "san-b" }) {
		t.Fatal("the refused space was created")
	}
}

// D61: a pool created while the controller removed its space, after the
// door read the space, is taken back: the controller's teardown, which
// started on a read that found no pool, is never raced by a pool.
func TestRegisterSharedPoolTakesBackAPoolThatRacedTheRemoval(t *testing.T) {
	t.Parallel()

	st, node, pool := newRemovingStore(t, false, true)

	err := store.RegisterSharedPool(t.Context(), st, node, pool, nil)
	if !errors.Is(err, store.ErrSharedSpaceRemoving) {
		t.Fatalf("want ErrSharedSpaceRemoving, got %v", err)
	}

	_, err = st.InMemory.StoragePools().Get(t.Context(), "node-a", "san")
	if !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("the pool that raced the removal stayed: %v", err)
	}

	got, _ := st.InMemory.Nodes().Get(t.Context(), "node-a")
	if apiv1.NodeInSharedSpace(got.Props, "san-a") {
		t.Fatal("the node got the property of a space being removed")
	}
}

// D61: `sp d` of the last pool of a space is refused while a volume of the
// space is left; a pool with another pool of the space beside it is not.
func TestSharedVolumesOfLastPool(t *testing.T) {
	t.Parallel()

	t.Run("thick", func(t *testing.T) {
		t.Parallel()
		testSharedVolumesOfLastPool(t, apiv1.StoragePoolKindSharedLVM, crdv1alpha1.SharedVolumeFormatRaw)
	})

	// The qcow2 volumes of a qcow2 pool hold it as raw ones do.
	t.Run("qcow2", func(t *testing.T) {
		t.Parallel()
		testSharedVolumesOfLastPool(t, apiv1.StoragePoolKindSharedLVMQcow2, crdv1alpha1.SharedVolumeFormatQcow2)
	})
}

func testSharedVolumesOfLastPool(t *testing.T, kind string, format crdv1alpha1.SharedVolumeFormat) {
	t.Helper()

	mem := store.NewInMemory()

	for _, node := range []string{"node-a", "node-b"} {
		err := mem.StoragePools().Create(t.Context(), &apiv1.StoragePool{
			NodeName: node, StoragePoolName: "san", ProviderKind: kind, SharedSpaceID: "san-a",
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	err := mem.SharedVolumes().Create(t.Context(), &crdv1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-1-00000"},
		Spec:       crdv1alpha1.SharedVolumeSpec{SharedSpaceID: "san-a", ResourceDefinition: "pvc-1", Format: format},
	})
	if err != nil {
		t.Fatal(err)
	}

	got, err := store.SharedVolumesOfLastPool(t.Context(), mem, "node-a", "san")
	if err != nil || len(got) != 0 {
		t.Fatalf("another pool of the space is left: %v %v", got, err)
	}

	err = mem.StoragePools().Delete(t.Context(), "node-b", "san")
	if err != nil {
		t.Fatal(err)
	}

	got, err = store.SharedVolumesOfLastPool(t.Context(), mem, "node-a", "san")
	if err != nil || !slices.Equal(got, []string{"pvc-1/0"}) {
		t.Fatalf("the last pool: want the volume, got %v %v", got, err)
	}
}

// D61 with snapshots: a frozen layer of the space holds the last pool's
// `sp d` as a volume does, even once every volume is gone.
func TestSharedLayersHoldTheLastPool(t *testing.T) {
	t.Parallel()

	mem := store.NewInMemory()

	err := mem.StoragePools().Create(t.Context(), &apiv1.StoragePool{
		NodeName: "node-a", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVMQcow2, SharedSpaceID: "san-a",
	})
	if err == nil {
		err = mem.SharedLayers().Create(t.Context(), &crdv1alpha1.SharedLayer{
			ObjectMeta: metav1.ObjectMeta{Name: "san-a.0000000a"},
			Spec:       crdv1alpha1.SharedLayerSpec{SharedSpaceID: "san-a", ID: "0000000a", LVName: "bsl_0000000a"},
		})
	}

	if err != nil {
		t.Fatal(err)
	}

	got, err := store.SharedVolumesOfLastPool(t.Context(), mem, "node-a", "san")
	if err != nil || !slices.Equal(got, []string{"layer san-a.0000000a"}) {
		t.Fatalf("want the layer to hold the last pool, got %v %v", got, err)
	}
}
