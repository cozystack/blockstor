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

package placer_test

import (
	"errors"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/placer"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
	"github.com/cozystack/blockstor/pkg/store"
)

// seedSharedPools creates n1..n3 with a SHARED_LVM_QCOW2 pool "san": n1 and
// n2 in space san-a, n3 in space san-b, each node carrying the property
// of its space.
func seedSharedPools(t *testing.T, st store.Store) {
	t.Helper()

	ctx := t.Context()

	for n, space := range map[string]string{"n1": "san-a", "n2": "san-a", "n3": "san-b"} {
		err := st.Nodes().Create(ctx, &apiv1.Node{
			Name: n, Type: apiv1.NodeTypeSatellite,
			Props: map[string]string{apiv1.SharedSpaceNodeProp(space): "true"},
		})
		if err != nil {
			t.Fatalf("seed node: %v", err)
		}
	}

	for _, sp := range []apiv1.StoragePool{
		{NodeName: "n1", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVMQcow2, FreeCapacity: 3000, SharedSpaceID: "san-a"},
		{NodeName: "n2", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVMQcow2, FreeCapacity: 3000, SharedSpaceID: "san-a"},
		{NodeName: "n3", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVMQcow2, FreeCapacity: 1000, SharedSpaceID: "san-b"},
	} {
		err := st.StoragePools().Create(ctx, &sp)
		if err != nil {
			t.Fatalf("seed pool: %v", err)
		}
	}
}

// An autoplace that names no shared pool never lands in one: the
// definition would get a DRBD replica on one copy of the data.
func TestPlaceSkipsUnnamedSharedPools(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	seedSharedPools(t, st)

	placed, _, err := placer.New(st).Place(t.Context(), "pvc-1", &apiv1.AutoSelectFilter{PlaceCount: 1})
	if err == nil && placed != 0 {
		t.Fatalf("placed %d replicas on %v without naming a shared pool", placed, replicaNodes(t, st, "pvc-1"))
	}
}

// docs/shared-lun.md D26: a node without the space's node property gets
// no replica in a pool of that space.
func TestPlaceSharedKindSkipsNodeOutsideSpace(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	seedSharedPools(t, st)

	node, err := st.Nodes().Get(t.Context(), "n2")
	if err != nil {
		t.Fatalf("get: %v", err)
	}

	node.Props = map[string]string{}

	err = st.Nodes().Update(t.Context(), &node)
	if err != nil {
		t.Fatalf("update: %v", err)
	}

	// Without n2, no space has two member nodes: refused, nothing written.
	placed, _, err := placer.New(st).Place(t.Context(), "pvc-1", &apiv1.AutoSelectFilter{PlaceCount: 2, StoragePool: "san"})
	if !errors.Is(err, placer.ErrNoSharedSpaceFits) {
		t.Fatalf("Place: %v; want ErrNoSharedSpaceFits", err)
	}

	if on := replicaNodes(t, st, "pvc-1"); len(on) != 0 || placed != 0 {
		t.Fatalf("placed %d on %v; n2 lacks the property of san-a", placed, on)
	}
}

// seedSpaces creates one SHARED_LVM pool "san" per node, in the space
// and with the free capacity given, each node a member of its space.
func seedSpaces(t *testing.T, st store.Store, pools map[string]struct {
	space string
	free  int64
},
) {
	t.Helper()

	for node, pool := range pools {
		err := st.Nodes().Create(t.Context(), &apiv1.Node{
			Name: node, Type: apiv1.NodeTypeSatellite,
			Props: map[string]string{apiv1.SharedSpaceNodeProp(pool.space): "true"},
		})
		if err != nil {
			t.Fatalf("seed node: %v", err)
		}

		err = st.StoragePools().Create(t.Context(), &apiv1.StoragePool{
			NodeName: node, StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM,
			SharedSpaceID: pool.space, FreeCapacity: pool.free,
		})
		if err != nil {
			t.Fatalf("seed pool: %v", err)
		}
	}
}

// docs/shared-lun.md 10.2: the space is chosen as one that holds all the
// replicas, not as the space of the pool with the most free capacity.
func TestPlaceSharedKindChoosesSpaceThatHoldsAll(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	seedSpaces(t, st, map[string]struct {
		space string
		free  int64
	}{
		"n1": {"san-big", 9000},
		"n2": {"san-a", 1000}, "n3": {"san-a", 1000},
		"n4": {"san-c", 5000}, "n5": {"san-c", 5000},
	})

	placed, _, err := placer.New(st).Place(t.Context(), "pvc-1", &apiv1.AutoSelectFilter{PlaceCount: 2, StoragePool: "san"})
	if err != nil {
		t.Fatalf("Place: %v", err)
	}

	// san-big has one node; of the spaces with two, san-c is the freer.
	on := replicaNodes(t, st, "pvc-1")
	if placed != 2 || !on["n4"] || !on["n5"] {
		t.Fatalf("placed %d on %v; want n4 and n5 of san-c", placed, on)
	}
}

func replicaNodes(t *testing.T, st store.Store, rd string) map[string]bool {
	t.Helper()

	got, err := st.Resources().ListByDefinition(t.Context(), rd)
	if err != nil {
		t.Fatalf("list: %v", err)
	}

	on := map[string]bool{}
	for i := range got {
		on[got[i].NodeName] = true
	}

	return on
}

// docs/shared-lun.md 10.2: on the shared kinds the space id is the one
// copy every replica attaches, so the anti-affinity inverts: two replicas
// go into the same space, never into two spaces.
func TestPlaceSharedKindKeepsReplicasInOneSpace(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	seedSharedPools(t, st)

	placed, want, err := placer.New(st).Place(t.Context(), "pvc-1", &apiv1.AutoSelectFilter{PlaceCount: 2, StoragePool: "san"})
	if err != nil {
		t.Fatalf("Place: %v", err)
	}

	on := replicaNodes(t, st, "pvc-1")
	if placed != 2 || want != 2 || !on["n1"] || !on["n2"] || on["n3"] {
		t.Fatalf("placed %d/%d on %v; want both replicas in space san-a (n1, n2)", placed, want, on)
	}
}

// A definition already in a space stays there: a new replica is not put
// in another space, even when no node of its own space is left.
func TestPlaceSharedKindFollowsExistingSpace(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	seedSharedPools(t, st)

	err := st.Resources().Create(t.Context(), &apiv1.Resource{
		Name:     "pvc-1",
		NodeName: "n3",
		Props:    map[string]string{apiv1.KeyStorPoolName: "san"},
	})
	if err != nil {
		t.Fatalf("seed replica: %v", err)
	}

	placed, _, err := placer.New(st).Place(t.Context(), "pvc-1", &apiv1.AutoSelectFilter{PlaceCount: 2, StoragePool: "san"})
	if err != nil {
		t.Fatalf("Place: %v", err)
	}

	on := replicaNodes(t, st, "pvc-1")
	if placed != 1 || on["n1"] || on["n2"] {
		t.Fatalf("placed %d, replicas on %v; a definition in san-b must not get a replica in san-a", placed, on)
	}
}

func TestDedupSpaces(t *testing.T) {
	t.Parallel()

	pools := []apiv1.StoragePool{
		{NodeName: "n1", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-a", FreeCapacity: 500},
		{NodeName: "n2", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-a", FreeCapacity: 500},
		{NodeName: "n3", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-b", FreeCapacity: 900},
		{NodeName: "n1", StoragePoolName: "thin", ProviderKind: apiv1.StoragePoolKindLVMThin, SharedSpaceID: "lun-1", FreeCapacity: 800},
		{NodeName: "n2", StoragePoolName: "thin", ProviderKind: apiv1.StoragePoolKindLVMThin, SharedSpaceID: "lun-1", FreeCapacity: 800},
		{NodeName: "n3", StoragePoolName: "thin", ProviderKind: apiv1.StoragePoolKindLVMThin, FreeCapacity: 100},
	}

	members := map[string]map[string]string{
		"n1": {apiv1.SharedSpaceNodeProp("san-a"): "true"},
		"n2": {apiv1.SharedSpaceNodeProp("san-a"): "true"},
		"n3": {apiv1.SharedSpaceNodeProp("san-b"): "true"},
	}

	names := func(got []apiv1.StoragePool) []string {
		out := make([]string, 0, len(got))
		for i := range got {
			out = append(out, got[i].NodeName+"/"+got[i].StoragePoolName)
		}

		return out
	}

	// Two replicas: san-b has one node and drops out, san-a keeps both
	// of its nodes, and the local pools of LUN lun-1 collapse to one.
	want := []string{"n1/san", "n2/san", "n1/thin", "n3/thin"}
	if got := names(placer.DedupSpaces(pools, 2, members)); !equalStrings(got, want) {
		t.Errorf("DedupSpaces(2) = %v, want %v", got, want)
	}

	// One replica: every space can hold it.
	want = []string{"n1/san", "n2/san", "n3/san", "n1/thin", "n3/thin"}
	if got := names(placer.DedupSpaces(pools, 1, members)); !equalStrings(got, want) {
		t.Errorf("DedupSpaces(1) = %v, want %v", got, want)
	}

	// 4.4: a pool on a node without the space's property counts for
	// nothing; san-a is then one member short of two replicas.
	delete(members, "n2")

	want = []string{"n1/thin", "n3/thin"}
	if got := names(placer.DedupSpaces(pools, 2, members)); !equalStrings(got, want) {
		t.Errorf("DedupSpaces(2) without n2's property = %v, want %v", got, want)
	}
}

// 4.4: the rows of a shared pool carry the space's capacity as its
// coordinator wrote it, less the volumes asked for and not created yet,
// except those of the definition being placed.
func TestSharedSpaceCapacity(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	ctx := t.Context()

	err := st.SharedSpaces().Create(ctx, &crdv1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"}, Spec: crdv1alpha1.SharedSpaceSpec{VGName: "san_a"},
		Status: crdv1alpha1.SharedSpaceStatus{TotalCapacity: 1000, FreeCapacity: 300},
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, vol := range []struct {
		rd    string
		size  int64
		phase crdv1alpha1.SharedVolumePhase
	}{
		{"pvc-other", 100, crdv1alpha1.SharedVolumePhaseCreating},
		{"pvc-new", 50, ""},
		{"pvc-done", 999, crdv1alpha1.SharedVolumePhaseReady},
	} {
		err = st.SharedVolumes().Create(ctx, &crdv1alpha1.SharedVolume{
			ObjectMeta: metav1.ObjectMeta{Name: store.SharedVolumeName(vol.rd, 0)},
			Spec: crdv1alpha1.SharedVolumeSpec{
				SharedSpaceID: "san-a", ResourceDefinition: vol.rd, Format: crdv1alpha1.SharedVolumeFormatRaw,
				VirtualSizeKib: vol.size, PhysicalSizeKib: vol.size,
			},
			Status: crdv1alpha1.SharedVolumeStatus{Phase: vol.phase},
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	pools := []apiv1.StoragePool{
		{NodeName: "n1", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-a", FreeCapacity: 500},
		{NodeName: "n1", StoragePoolName: "lvm", ProviderKind: apiv1.StoragePoolKindLVM, SharedSpaceID: "san-a", FreeCapacity: 500},
	}

	got, err := placer.SharedSpaceCapacity(ctx, st, pools, "pvc-new")
	if err != nil {
		t.Fatal(err)
	}

	if got[0].FreeCapacity != 200 || got[0].TotalCapacity != 1000 || got[1].FreeCapacity != 500 || pools[0].FreeCapacity != 500 {
		t.Fatalf("got %+v from %+v", got, pools)
	}
}

// QN5: growthReservePercent keeps the last N % of the VG from new
// volumes of either kind while a qcow2 volume below its cap exists; it
// has no effect at 0 or when every qcow2 volume reached its cap.
func TestSharedSpaceGrowthReserve(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		pct           int32
		physical, max int64
		free          int64
	}{
		"off by default":           {0, 100, 500, 300},
		"a qcow2 volume can grow":  {10, 100, 500, 200},
		"every volume at its cap":  {10, 500, 500, 300},
		"reserve larger than free": {50, 100, 500, 0},
	} {
		st := store.NewInMemory()
		ctx := t.Context()

		space := &crdv1alpha1.SharedSpace{
			ObjectMeta: metav1.ObjectMeta{Name: "san-a"}, Spec: crdv1alpha1.SharedSpaceSpec{VGName: "san_a"},
			Status: crdv1alpha1.SharedSpaceStatus{TotalCapacity: 1000, FreeCapacity: 300},
		}
		space.Spec.Qcow2.GrowthReservePercent = tc.pct

		if err := st.SharedSpaces().Create(ctx, space); err != nil {
			t.Fatal(err)
		}

		err := st.SharedVolumes().Create(ctx, &crdv1alpha1.SharedVolume{
			ObjectMeta: metav1.ObjectMeta{Name: store.SharedVolumeName("pvc-q", 0)},
			Spec: crdv1alpha1.SharedVolumeSpec{
				SharedSpaceID: "san-a", ResourceDefinition: "pvc-q", Format: crdv1alpha1.SharedVolumeFormatQcow2,
				VirtualSizeKib: tc.max, PhysicalSizeKib: tc.physical, MaxPhysicalSizeKib: tc.max,
			},
			Status: crdv1alpha1.SharedVolumeStatus{Phase: crdv1alpha1.SharedVolumePhaseReady, PhysicalSizeKib: tc.physical},
		})
		if err != nil {
			t.Fatal(err)
		}

		pools := []apiv1.StoragePool{
			{NodeName: "n1", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-a"},
			{NodeName: "n1", StoragePoolName: "q", ProviderKind: apiv1.StoragePoolKindSharedLVMQcow2, SharedSpaceID: "san-a"},
		}

		got, err := placer.SharedSpaceCapacity(ctx, st, pools, "pvc-new")
		if err != nil {
			t.Fatal(err)
		}

		if got[0].FreeCapacity != tc.free || got[1].FreeCapacity != tc.free {
			t.Errorf("%s: free %d and %d, want %d", name, got[0].FreeCapacity, got[1].FreeCapacity, tc.free)
		}
	}
}

// The placer's capacity gate reads the space, not a node's older row.
func TestPlaceReadsTheSharedSpaceCapacity(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	seedSharedPools(t, st)
	ctx := t.Context()

	err := st.SharedSpaces().Create(ctx, &crdv1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"}, Spec: crdv1alpha1.SharedSpaceSpec{VGName: "san_a"},
		Status: crdv1alpha1.SharedSpaceStatus{TotalCapacity: 3000, FreeCapacity: 100},
	})
	if err != nil {
		t.Fatal(err)
	}

	err = st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-1"})
	if err != nil {
		t.Fatal(err)
	}

	err = st.VolumeDefinitions().Create(ctx, "pvc-1", &apiv1.VolumeDefinition{VolumeNumber: 0, SizeKib: 2000})
	if err != nil {
		t.Fatal(err)
	}

	_, _, err = placer.New(st).Place(ctx, "pvc-1", &apiv1.AutoSelectFilter{PlaceCount: 2, StoragePool: "san"})

	var capErr *placer.CapacityShortfallError
	if !errors.As(err, &capErr) {
		t.Fatalf("got %v; the space has 100 KiB free, its rows say 3000", err)
	}
}

// seedQcow2Space creates nodes n1 and n2 with a pool "san" of the given
// kind in space san-a, whose coordinator recorded free of total KiB,
// and a definition pvc-1 with one volume of sizeKib.
func seedQcow2Space(t *testing.T, st *store.InMemory, kind string, free, total, sizeKib int64) {
	t.Helper()

	ctx := t.Context()

	err := st.SharedSpaces().Create(ctx, &crdv1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"}, Spec: crdv1alpha1.SharedSpaceSpec{VGName: "san_a"},
		Status: crdv1alpha1.SharedSpaceStatus{TotalCapacity: total, FreeCapacity: free, ExtentSizeKib: 4 << 10},
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, node := range []string{"n1", "n2"} {
		err = st.Nodes().Create(ctx, &apiv1.Node{
			Name: node, Type: apiv1.NodeTypeSatellite,
			Props: map[string]string{apiv1.SharedSpaceNodeProp("san-a"): "true"},
		})
		if err != nil {
			t.Fatal(err)
		}

		err = st.StoragePools().Create(ctx, &apiv1.StoragePool{
			NodeName: node, StoragePoolName: "san", ProviderKind: kind, SharedSpaceID: "san-a",
			FreeCapacity: free, TotalCapacity: total,
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	err = st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-1"})
	if err != nil {
		t.Fatal(err)
	}

	err = st.VolumeDefinitions().Create(ctx, "pvc-1", &apiv1.VolumeDefinition{VolumeNumber: 0, SizeKib: sizeKib})
	if err != nil {
		t.Fatal(err)
	}
}

// QN5: a qcow2 volume takes from the volume group only its initial
// allocation, so its virtual size is bounded by the over-subscription
// ratios alone, as on LVM_THIN; a raw shared volume needs its whole
// size free.
func TestPlaceQcow2NeedsOnlyItsInitialAllocation(t *testing.T) {
	t.Parallel()

	const gib = int64(1) << 20

	for name, tc := range map[string]struct {
		kind        string
		free, total int64
		size        int64
		ratio       string
		placed      bool
	}{
		"qcow2 of 1 TiB on 8 GiB free under a ratio that allows it": {
			kind: apiv1.StoragePoolKindSharedLVMQcow2, free: 8 * gib, total: 8 * gib, size: 1024 * gib, ratio: "200", placed: true,
		},
		"qcow2 of 100 GiB on 7.7 GiB free under the default ratio": {
			kind: apiv1.StoragePoolKindSharedLVMQcow2, free: 8077312, total: 20 * gib, size: 100 * gib, placed: true,
		},
		"qcow2 of 1 TiB on 8 GiB free under the default ratio": {
			kind: apiv1.StoragePoolKindSharedLVMQcow2, free: 8 * gib, total: 8 * gib, size: 1024 * gib,
		},
		"qcow2 whose initial allocation does not fit": {
			kind: apiv1.StoragePoolKindSharedLVMQcow2, free: 1 << 10, total: 8 * gib, size: 10 * gib, ratio: "200000",
		},
		"raw of 1 TiB on 8 GiB free": {
			kind: apiv1.StoragePoolKindSharedLVM, free: 8 * gib, total: 8 * gib, size: 1024 * gib, ratio: "200",
		},
	} {
		st := store.NewInMemory()
		seedQcow2Space(t, st, tc.kind, tc.free, tc.total, tc.size)

		if tc.ratio != "" {
			err := st.ControllerProps().Set(t.Context(), map[string]string{"MaxOversubscriptionRatio": tc.ratio})
			if err != nil {
				t.Fatal(err)
			}
		}

		placed, _, err := placer.New(st).Place(t.Context(), "pvc-1", &apiv1.AutoSelectFilter{PlaceCount: 2, StoragePool: "san"})

		switch {
		case tc.placed && (err != nil || placed != 2):
			t.Errorf("%s: placed %d: %v", name, placed, err)
		case !tc.placed && err == nil:
			t.Errorf("%s: placed %d on %v", name, placed, replicaNodes(t, st, "pvc-1"))
		}
	}
}

// A qcow2 volume that does not fit because of the LV it starts with is
// refused with that LV's size, not its virtual size, and with the reason:
// a 128 MiB volume needs more than the 508 MiB a small space has, since
// its cap keeps suspendBelowMiB of headroom (docs/shared-lun-qcow2.md
// 4.2, 4.3). A raw volume's shortfall is its own size.
func TestAQcow2ShortfallNamesTheInitialLV(t *testing.T) {
	t.Parallel()

	const virtual = 131072

	for name, tc := range map[string]struct {
		kind  string
		free  int64
		qcow2 bool
	}{
		"qcow2": {kind: apiv1.StoragePoolKindSharedLVMQcow2, free: 520192, qcow2: true},
		"raw":   {kind: apiv1.StoragePoolKindSharedLVM, free: 65536},
	} {
		st := store.NewInMemory()
		seedQcow2Space(t, st, tc.kind, tc.free, tc.free, virtual)

		_, _, err := placer.New(st).Place(t.Context(), "pvc-1", &apiv1.AutoSelectFilter{PlaceCount: 2, StoragePool: "san"})

		var capErr *placer.CapacityShortfallError
		if !errors.As(err, &capErr) {
			t.Fatalf("%s: got %v", name, err)
		}

		initial, _ := thin.Sizes(&crdv1alpha1.SharedSpaceQcow2{}, 4<<10, virtual)

		switch {
		case tc.qcow2 && (capErr.RequiredKib != initial || capErr.VirtualKib != virtual || capErr.MaxFreeKib != tc.free ||
			!strings.Contains(capErr.Error(), "a qcow2 volume of 131072 KiB starts with an LV of")):
			t.Errorf("%s: %+v %q, want the initial LV of %d KiB", name, capErr, capErr.Error(), initial)
		case !tc.qcow2 && (capErr.RequiredKib != virtual || capErr.VirtualKib != 0 || capErr.Qcow2Reason() != ""):
			t.Errorf("%s: %+v", name, capErr)
		}
	}
}

func equalStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}

	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}

	return true
}
