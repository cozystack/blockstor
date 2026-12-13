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

package controller_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/finalizers"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/store"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
)

// directFixture is a definition pvc-1 with a replica on n1 in a pool of
// kind, its volume 0, and a Snapshot of it written straight into the
// store as kubectl writes one: no shared label, a node list, a
// satellite's finalizer, no volume definitions (S47).
func directFixture(t *testing.T, kind string, mutate func(*blockstoriov1alpha1.SharedVolume)) client.Client {
	t.Helper()

	vol := &blockstoriov1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: store.SharedVolumeName("pvc-1", 0)},
		Spec: blockstoriov1alpha1.SharedVolumeSpec{
			SharedSpaceID: "san-a", ResourceDefinition: "pvc-1", Format: blockstoriov1alpha1.SharedVolumeFormatQcow2,
			VirtualSizeKib: 1 << 20, PhysicalSizeKib: 4096, MaxPhysicalSizeKib: 1 << 21,
			Attach: blockstoriov1alpha1.SharedVolumeAttach{Epoch: 3},
			Top:    &blockstoriov1alpha1.SharedVolumeTop{ID: takeTop, LVName: layer.LVName(takeTop), PhysicalSizeKib: 4096},
		},
	}
	if mutate != nil {
		mutate(vol)
	}

	objs := []client.Object{
		&blockstoriov1alpha1.ResourceDefinition{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-1", UID: "rd-uid"},
			Spec: blockstoriov1alpha1.ResourceDefinitionSpec{
				VolumeDefinitions: []blockstoriov1alpha1.ResourceDefinitionVolume{{VolumeNumber: 0, SizeKib: 1 << 20}},
			},
		},
		&blockstoriov1alpha1.StoragePool{
			ObjectMeta: metav1.ObjectMeta{Name: "san.n1"},
			Spec:       blockstoriov1alpha1.StoragePoolSpec{NodeName: "n1", PoolName: "san", ProviderKind: kind, SharedSpaceID: "san-a"},
		},
		&blockstoriov1alpha1.Resource{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-1.n1"},
			Spec:       blockstoriov1alpha1.ResourceSpec{ResourceDefinitionName: "pvc-1", NodeName: "n1", StoragePool: "san"},
		},
		&blockstoriov1alpha1.SharedSpace{
			ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
			Status:     blockstoriov1alpha1.SharedSpaceStatus{ExtentSizeKib: 4096},
		},
		vol,
		&blockstoriov1alpha1.Snapshot{
			ObjectMeta: metav1.ObjectMeta{
				Name: "pvc-1.snap1", CreationTimestamp: metav1.NewTime(takeStart),
				Finalizers: []string{finalizers.SnapshotNode("n1")},
			},
			Spec: blockstoriov1alpha1.SnapshotSpec{ResourceDefinitionName: "pvc-1", SnapshotName: "snap1", Nodes: []string{"n1"}},
		},
	}

	return fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&blockstoriov1alpha1.SharedVolume{}, &blockstoriov1alpha1.SharedSpace{},
			&blockstoriov1alpha1.SharedLayer{}, &blockstoriov1alpha1.Snapshot{}).
		WithObjects(objs...).Build()
}

// classify runs the snapshot controller's pass, which sends a shared
// snapshot to the shared path.
func classify(t *testing.T, cli client.Client) {
	t.Helper()

	r := &controllerpkg.SnapshotReconciler{Client: cli, Store: storek8s.New(cli)}

	_, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: "pvc-1.snap1"}})
	if err != nil {
		t.Fatal(err)
	}
}

func completeCondition(snap *blockstoriov1alpha1.Snapshot) *metav1.Condition {
	return apimeta.FindStatusCondition(snap.Status.Conditions, blockstoriov1alpha1.SnapshotStatusConditionType)
}

// S47: a Snapshot of a qcow2 shared definition written straight into the
// store is classified by the snapshot controller and taken by the shared
// one, from the object alone.
func TestASnapshotWrittenDirectlyIsTaken(t *testing.T) {
	t.Parallel()

	cli := directFixture(t, apiv1.StoragePoolKindSharedLVMQcow2, nil)

	classify(t, cli)

	snap := takeSnapshot(t, cli)
	if !controllerpkg.IsSharedSnapshot(&snap) || len(snap.Spec.Nodes) != 0 || len(snap.Finalizers) != 0 ||
		len(snap.Spec.VolumeDefinitions) != 1 || snap.Spec.VolumeDefinitions[0].SizeKib != 1<<20 {
		t.Fatalf("not classified: labels %v, nodes %v, finalizers %v, volumes %+v",
			snap.Labels, snap.Spec.Nodes, snap.Finalizers, snap.Spec.VolumeDefinitions)
	}

	// The per-node path leaves it alone from here on.
	classify(t, cli)

	if snap := takeSnapshot(t, cli); snap.Spec.SuspendIO || len(snap.Status.Flags) != 0 {
		t.Fatalf("the per-node path acted on a shared snapshot: %+v", snap)
	}

	takeReconcile(t, cli, takeStart)

	if snap := takeSnapshot(t, cli); snap.Annotations[blockstoriov1alpha1.SnapshotAnnotationSharedCut] != "" ||
		snap.Annotations[blockstoriov1alpha1.SnapshotAnnotationSharedTakePrefix+"0"] == "" {
		t.Fatalf("the take recorded no plan or a cut: %v", snap.Annotations)
	}

	vol := takeVolume(t, cli)
	vol.Status.NextTop = &blockstoriov1alpha1.SharedVolumeTopStatus{ID: vol.Spec.NextTop.ID, LVUUID: "u", PhysicalSizeKib: 4096}

	if err := cli.Status().Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}

	takeReconcile(t, cli, takeStart.Add(time.Second))
	takeReconcile(t, cli, takeStart.Add(2*time.Second))

	snap = takeSnapshot(t, cli)
	if !slices.Contains(snap.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagSuccessful) ||
		len(snap.Spec.SharedLayers) != 1 || snap.Spec.SharedLayers[0].Layer != layer.ObjectName("san-a", takeTop) {
		t.Fatalf("not taken: flags %v, layers %+v", snap.Status.Flags, snap.Spec.SharedLayers)
	}
}

// S20, S47: a Snapshot of a raw shared definition written straight into
// the store fails with the reason a door answers FAIL_SNAPSHOTS_NOT_SUPPORTED.
func TestASnapshotOfARawDefinitionWrittenDirectlyIsRefused(t *testing.T) {
	t.Parallel()

	cli := directFixture(t, apiv1.StoragePoolKindSharedLVM, nil)

	classify(t, cli)

	snap := takeSnapshot(t, cli)

	cond := completeCondition(&snap)
	if !slices.Contains(snap.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagFailed) ||
		cond == nil || cond.Reason != blockstoriov1alpha1.SnapshotReasonNotSupported || snap.Spec.SuspendIO {
		t.Fatalf("not refused: flags %v, condition %+v", snap.Status.Flags, cond)
	}
}

// S47: the checks REST made before writing a shared snapshot fail one
// written straight into the store, with the reason and the message a
// door answers, before anything is written to its volume.
func TestASharedSnapshotWrittenDirectlyIsChecked(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		mutate func(*blockstoriov1alpha1.SharedVolume)
		reason string
	}{
		{"attached on two nodes", func(v *blockstoriov1alpha1.SharedVolume) {
			v.Spec.Attach = blockstoriov1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"n1", "n2"}, WriterNode: "n1"}
		}, blockstoriov1alpha1.SnapshotReasonInUse},
		{"a chain change pending", func(v *blockstoriov1alpha1.SharedVolume) {
			v.Spec.NextTop = &blockstoriov1alpha1.SharedVolumeTop{ID: "0c0c0c0c", LVName: layer.LVName("0c0c0c0c"), PhysicalSizeKib: 4096}
		}, blockstoriov1alpha1.SnapshotReasonInUse},
		{"a sealed chain", sealedChain, blockstoriov1alpha1.SnapshotReasonChainSealed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cli := directFixture(t, apiv1.StoragePoolKindSharedLVMQcow2, tc.mutate)
			if tc.reason == blockstoriov1alpha1.SnapshotReasonChainSealed {
				nameEveryLayer(t, cli)
			}

			before := takeVolume(t, cli)

			classify(t, cli)
			takeReconcile(t, cli, takeStart)

			snap := takeSnapshot(t, cli)

			cond := completeCondition(&snap)
			if !slices.Contains(snap.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagFailed) ||
				cond == nil || cond.Reason != tc.reason || cond.Message == "" {
				t.Fatalf("not refused: flags %v, condition %+v", snap.Status.Flags, cond)
			}

			if after := takeVolume(t, cli); after.Generation != before.Generation || after.ResourceVersion != before.ResourceVersion {
				t.Fatalf("the refused take wrote the volume: %+v", after.Spec)
			}
		})
	}
}

// sealedChain fills the volume's chain to its bound.
func sealedChain(v *blockstoriov1alpha1.SharedVolume) {
	for i := range blockstoriov1alpha1.MaxChainEntries {
		id := fmt.Sprintf("1%07x", i)
		v.Spec.Chain = append(v.Spec.Chain, blockstoriov1alpha1.SharedChainEntry{
			Layer: layer.ObjectName("san-a", id), ID: id, LVName: layer.LVName(id),
		})
	}
}

// nameEveryLayer names every layer of the volume's chain from another
// snapshot, so no merge can shorten it (S28).
func nameEveryLayer(t *testing.T, cli client.Client) {
	t.Helper()

	vol := takeVolume(t, cli)

	named := make([]blockstoriov1alpha1.SnapshotSharedLayer, 0, len(vol.Spec.Chain))
	for _, entry := range vol.Spec.Chain {
		named = append(named, blockstoriov1alpha1.SnapshotSharedLayer{Layer: entry.Layer})
	}

	old := &blockstoriov1alpha1.Snapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pvc-1.old", Labels: map[string]string{blockstoriov1alpha1.SnapshotLabelSharedSpace: "san-a"},
		},
		Spec: blockstoriov1alpha1.SnapshotSpec{ResourceDefinitionName: "pvc-1", SnapshotName: "old", SharedLayers: named},
	}

	if err := cli.Create(t.Context(), old); err != nil {
		t.Fatal(err)
	}

	old.Status.Flags = []string{blockstoriov1alpha1.SnapshotStatusFlagSuccessful}
	if err := cli.Status().Update(t.Context(), old); err != nil {
		t.Fatal(err)
	}
}

// mixedGroupFixture is directFixture with its snapshot in the group g of
// two written with the generic fields, beside pvc-l/snap1 of a
// definition in an LVM-thin pool, as kubectl writes a group.
func mixedGroupFixture(t *testing.T) client.Client {
	t.Helper()

	cli := directFixture(t, apiv1.StoragePoolKindSharedLVMQcow2, nil)
	ctx := t.Context()

	snap := takeSnapshot(t, cli)
	snap.Spec.GroupID, snap.Spec.GroupSize = "g", 2

	objs := []client.Object{
		&blockstoriov1alpha1.ResourceDefinition{ObjectMeta: metav1.ObjectMeta{Name: "pvc-l"}},
		&blockstoriov1alpha1.StoragePool{
			ObjectMeta: metav1.ObjectMeta{Name: "thin.n1"},
			Spec:       blockstoriov1alpha1.StoragePoolSpec{NodeName: "n1", PoolName: "thin", ProviderKind: apiv1.StoragePoolKindLVMThin},
		},
		&blockstoriov1alpha1.Resource{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-l.n1"},
			Spec:       blockstoriov1alpha1.ResourceSpec{ResourceDefinitionName: "pvc-l", NodeName: "n1", StoragePool: "thin"},
		},
	}

	for _, obj := range objs {
		if err := cli.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}

	if err := cli.Update(ctx, &snap); err != nil {
		t.Fatal(err)
	}

	return cli
}

// writeLocalMember writes pvc-l/snap1, the member of group g outside the
// shared pool.
func writeLocalMember(t *testing.T, cli client.Client) {
	t.Helper()

	err := cli.Create(t.Context(), &blockstoriov1alpha1.Snapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-l.snap1", CreationTimestamp: metav1.NewTime(takeStart)},
		Spec: blockstoriov1alpha1.SnapshotSpec{
			ResourceDefinitionName: "pvc-l", SnapshotName: "snap1", Nodes: []string{"n1"}, GroupID: "g", GroupSize: 2,
			VolumeDefinitions: []blockstoriov1alpha1.SnapshotVolumeRef{{VolumeNumber: 0, SizeKib: 1 << 20}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
}

// reconcileMember runs the snapshot controller's pass on name.
func reconcileMember(t *testing.T, cli client.Client, name string) {
	t.Helper()

	r := &controllerpkg.SnapshotReconciler{Client: cli, Store: storek8s.New(cli)}

	_, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: name}})
	if err != nil {
		t.Fatal(err)
	}
}

// S47: a group written with kubectl that mixes a qcow2 shared definition
// with another pool would never assemble, the shared member leaving the
// suspend group for a batch counting the group's size. Whichever member
// comes first, the controller fails every member with the reason
// MixedBatch, and the message says what to write instead.
func TestAMixedGroupWrittenDirectlyFailsWhole(t *testing.T) {
	t.Parallel()

	for _, order := range []string{"local member first", "shared member first"} {
		t.Run(order, func(t *testing.T) {
			t.Parallel()

			cli := mixedGroupFixture(t)

			if order == "local member first" {
				writeLocalMember(t, cli)
				classify(t, cli)
			} else {
				classify(t, cli)
				writeLocalMember(t, cli)
				reconcileMember(t, cli, "pvc-l.snap1")
			}

			for _, name := range []string{"pvc-1.snap1", "pvc-l.snap1"} {
				var snap blockstoriov1alpha1.Snapshot
				if err := cli.Get(t.Context(), client.ObjectKey{Name: name}, &snap); err != nil {
					t.Fatal(err)
				}

				cond := completeCondition(&snap)
				if !slices.Contains(snap.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagFailed) || cond == nil ||
					cond.Reason != blockstoriov1alpha1.SnapshotReasonMixedBatch || !strings.Contains(cond.Message, "batch of their own") {
					t.Fatalf("%s not failed as a mixed group: flags %v, condition %+v", name, snap.Status.Flags, cond)
				}
			}
		})
	}
}

// S47: the member outside the shared pool, reconciled while the qcow2
// member is not classified yet, fails the group at once: the per-node
// barrier never suspends it waiting for a member that will not join.
func TestAMixedGroupFailsBeforeItsSharedMemberIsClassified(t *testing.T) {
	t.Parallel()

	cli := mixedGroupFixture(t)
	writeLocalMember(t, cli)
	reconcileMember(t, cli, "pvc-l.snap1")

	for _, name := range []string{"pvc-1.snap1", "pvc-l.snap1"} {
		var snap blockstoriov1alpha1.Snapshot
		if err := cli.Get(t.Context(), client.ObjectKey{Name: name}, &snap); err != nil {
			t.Fatal(err)
		}

		if cond := completeCondition(&snap); cond == nil || cond.Reason != blockstoriov1alpha1.SnapshotReasonMixedBatch ||
			snap.Spec.SuspendIO {
			t.Fatalf("%s: suspend %v, condition %+v", name, snap.Spec.SuspendIO, cond)
		}
	}
}

// The doors write the shared entries of a request mixing pools as a batch
// under an id of their own: such a request is no mixed group.
func TestADoorsBatchBesideAGroupIsNotMixed(t *testing.T) {
	t.Parallel()

	cli := mixedGroupFixture(t)

	snap := takeSnapshot(t, cli)
	snap.Spec.GroupID, snap.Spec.GroupSize = "", 0
	snap.Labels = map[string]string{blockstoriov1alpha1.SnapshotLabelSharedSpace: "san-a"}
	snap.Annotations = map[string]string{blockstoriov1alpha1.SnapshotAnnotationSharedBatch: "other:2"}

	if err := cli.Update(t.Context(), &snap); err != nil {
		t.Fatal(err)
	}

	writeLocalMember(t, cli)
	reconcileMember(t, cli, "pvc-l.snap1")

	if snap := takeSnapshot(t, cli); len(snap.Status.Flags) != 0 {
		t.Fatalf("the door's batch was failed: %+v", snap.Status)
	}
}
