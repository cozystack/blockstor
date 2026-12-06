// SPDX-License-Identifier: Apache-2.0

package store_test

import (
	"errors"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// docs/storage-pool-lost.md 4.2: a new space with a lost space's volume
// group name is refused while a node that exists reports devices of the
// lost one; an entry of a node that is gone blocks nothing, and node
// lost drops the node's entry.
func TestANewSpaceWaitsForTheLeftoversOfALostOne(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	mem := store.NewInMemory()
	node := &apiv1.Node{Name: "node-a", ServedProviders: []string{apiv1.StoragePoolKindSharedLVM}}

	if err := mem.Nodes().Create(ctx, node); err != nil {
		t.Fatal(err)
	}

	err := mem.SharedSpaces().Create(ctx, &crdv1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-old"},
		Spec: crdv1alpha1.SharedSpaceSpec{VGName: "san_a", Lost: &crdv1alpha1.StorageLost{
			At: metav1.Now(), Requester: "admin", Pool: "node-a/san",
		}},
		Status: crdv1alpha1.SharedSpaceStatus{LostLeftovers: []crdv1alpha1.SharedSpaceLeftover{
			{Node: "node-a", Devices: []string{"LVM-vguuidlvuuid"}},
			{Node: "node-gone", VDUSE: []string{"blockstor-pvc-1_00000"}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	pool := func(vg string) *apiv1.StoragePool {
		return &apiv1.StoragePool{
			NodeName: "node-a", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM,
			SharedSpaceID: "san-new", Props: map[string]string{"StorDriver/LvmVg": vg},
		}
	}

	err = store.RegisterSharedPool(ctx, mem, node, pool("san_a"), nil)
	if !errors.Is(err, store.ErrLostLeftovers) {
		t.Fatalf("a new space over a lost one's leftovers: %v", err)
	}

	if err = store.CascadeOrphansForLostNode(ctx, mem, "node-a"); err != nil {
		t.Fatal(err)
	}

	space, err := mem.SharedSpaces().Get(ctx, "san-old")
	if err != nil || len(space.Status.LostLeftovers) != 1 || space.Status.LostLeftovers[0].Node != "node-gone" {
		t.Fatalf("leftovers after node lost: %+v %v", space.Status.LostLeftovers, err)
	}

	err = store.RegisterSharedPool(ctx, mem, node, pool("san_a"), nil)
	if err != nil {
		t.Fatalf("an entry of a node that is gone blocked the new space: %v", err)
	}
}

// Another volume group name is not held by a lost space's leftovers.
func TestLeftoversHoldOnlyTheirVolumeGroupName(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	mem := store.NewInMemory()
	node := &apiv1.Node{Name: "node-a", ServedProviders: []string{apiv1.StoragePoolKindSharedLVM}}

	if err := mem.Nodes().Create(ctx, node); err != nil {
		t.Fatal(err)
	}

	err := mem.SharedSpaces().Create(ctx, &crdv1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-old"},
		Spec: crdv1alpha1.SharedSpaceSpec{VGName: "san_a", Lost: &crdv1alpha1.StorageLost{
			At: metav1.Now(), Requester: "admin", Pool: "node-a/san",
		}},
		Status: crdv1alpha1.SharedSpaceStatus{LostLeftovers: []crdv1alpha1.SharedSpaceLeftover{
			{Node: "node-a", Devices: []string{"LVM-vguuidlvuuid"}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	err = store.RegisterSharedPool(ctx, mem, node, &apiv1.StoragePool{
		NodeName: "node-a", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM,
		SharedSpaceID: "san-new", Props: map[string]string{"StorDriver/LvmVg": "san_b"},
	}, nil)
	if err != nil {
		t.Fatalf("another volume group name was refused: %v", err)
	}
}
