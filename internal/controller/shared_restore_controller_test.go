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
	"bytes"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/store"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
)

const restoreLayerID = "0000000a"

// restoreFixture is a shared snapshot pvc-1.snap1 naming a Ready layer,
// taken when taken, the layer being removed when removing, and a
// definition pvc-2 whose volume 0 is declared restored from it, as any
// door writes it (S47).
func restoreFixture(t *testing.T, taken, removing bool) client.Client {
	t.Helper()

	layerName := layer.ObjectName("san-a", restoreLayerID)

	snap := &blockstoriov1alpha1.Snapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pvc-1.snap1", Labels: map[string]string{blockstoriov1alpha1.SnapshotLabelSharedSpace: "san-a"},
		},
		Spec: blockstoriov1alpha1.SnapshotSpec{
			ResourceDefinitionName: "pvc-1", SnapshotName: "snap1",
			VolumeDefinitions: []blockstoriov1alpha1.SnapshotVolumeRef{{VolumeNumber: 0, SizeKib: 1 << 20}},
		},
	}
	if taken {
		snap.Spec.SharedLayers = []blockstoriov1alpha1.SnapshotSharedLayer{{VolumeNumber: 0, Layer: layerName}}
		snap.Status.Flags = []string{blockstoriov1alpha1.SnapshotStatusFlagSuccessful}
	}

	objs := []client.Object{
		&blockstoriov1alpha1.SharedSpace{
			ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
			Status:     blockstoriov1alpha1.SharedSpaceStatus{ExtentSizeKib: 4096},
		},
		&blockstoriov1alpha1.SharedLayer{
			ObjectMeta: metav1.ObjectMeta{Name: layerName},
			Spec: blockstoriov1alpha1.SharedLayerSpec{
				SharedSpaceID: "san-a", ID: restoreLayerID, LVName: layer.LVName(restoreLayerID), VirtualSizeKib: 1 << 20,
				Removing: removing,
			},
			Status: blockstoriov1alpha1.SharedLayerStatus{Phase: blockstoriov1alpha1.SharedLayerPhaseReady},
		},
		snap,
		&blockstoriov1alpha1.ResourceDefinition{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-2", UID: "rd-2", Generation: 3},
			Spec: blockstoriov1alpha1.ResourceDefinitionSpec{
				VolumeDefinitions: []blockstoriov1alpha1.ResourceDefinitionVolume{{
					VolumeNumber: 0, SizeKib: 2 << 20,
					Props: map[string]string{store.RestoreFromSnapshotProp: take.Marker("pvc-1", "snap1")},
				}},
			},
		},
	}

	return fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&blockstoriov1alpha1.SharedVolume{}, &blockstoriov1alpha1.SharedSpace{},
			&blockstoriov1alpha1.SharedLayer{}, &blockstoriov1alpha1.Snapshot{}, &blockstoriov1alpha1.ResourceDefinition{}).
		WithObjects(objs...).Build()
}

func restoreReconcile(t *testing.T, cli client.Client) reconcile.Result {
	t.Helper()

	st := storek8s.New(cli)
	r := &controllerpkg.SharedRestoreReconciler{
		Client: cli, Store: st, Shared: st, Random: bytes.NewReader([]byte{12, 12, 12, 12}),
	}

	res, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: "pvc-2"}})
	if err != nil {
		t.Fatal(err)
	}

	return res
}

func restoreCondition(t *testing.T, cli client.Client) *metav1.Condition {
	t.Helper()

	var rd blockstoriov1alpha1.ResourceDefinition
	if err := cli.Get(t.Context(), client.ObjectKey{Name: "pvc-2"}, &rd); err != nil {
		t.Fatal(err)
	}

	return apimeta.FindStatusCondition(rd.Status.Conditions, blockstoriov1alpha1.ResourceDefinitionConditionSharedVolumesRestored)
}

func restoreTarget(t *testing.T, cli client.Client) blockstoriov1alpha1.ResourceDefinition {
	t.Helper()

	var rd blockstoriov1alpha1.ResourceDefinition
	if err := cli.Get(t.Context(), client.ObjectKey{Name: "pvc-2"}, &rd); err != nil {
		t.Fatal(err)
	}

	return rd
}

func restoredVolume(t *testing.T, cli client.Client) (blockstoriov1alpha1.SharedVolume, bool) {
	t.Helper()

	var vol blockstoriov1alpha1.SharedVolume

	err := cli.Get(t.Context(), client.ObjectKey{Name: store.SharedVolumeName("pvc-2", 0)}, &vol)
	if apierrors.IsNotFound(err) {
		return vol, false
	}

	if err != nil {
		t.Fatal(err)
	}

	return vol, true
}

// S10, S47: a volume definition declared restored from a shared snapshot
// gets its SharedVolume over the snapshot's layer from the controller,
// owned by its definition, and the definition reports it restored at its
// generation.
func TestASharedRestoreDeclaredOnAVolumeIsMade(t *testing.T) {
	t.Parallel()

	cli := restoreFixture(t, true, false)

	if res := restoreReconcile(t, cli); res.RequeueAfter != 0 {
		t.Fatalf("a restore that is done requeued: %+v", res)
	}

	vol, ok := restoredVolume(t, cli)
	if !ok || vol.Labels[take.LabelRestoredFrom] != layer.ObjectName("san-a", restoreLayerID) || len(vol.Spec.Chain) != 1 ||
		vol.Spec.VirtualSizeKib != 2<<20 || vol.Spec.Top == nil || !vol.Spec.Top.Pristine ||
		len(vol.OwnerReferences) != 1 || vol.OwnerReferences[0].UID != "rd-2" {
		t.Fatalf("restored volume: %v, %+v", ok, vol)
	}

	// The declaration is gone with the restore done, and the condition is
	// at the generation without it, where a door waiting on it reads it.
	rd := restoreTarget(t, cli)
	if _, declared := rd.Spec.VolumeDefinitions[0].Props[store.RestoreFromSnapshotProp]; declared {
		t.Fatalf("the restore declaration was kept: %+v", rd.Spec.VolumeDefinitions[0].Props)
	}

	cond := restoreCondition(t, cli)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.ObservedGeneration != rd.Generation {
		t.Fatalf("condition: %+v at generation %d", cond, rd.Generation)
	}

	// A pass over a restored definition changes nothing.
	restoreReconcile(t, cli)

	if again, _ := restoredVolume(t, cli); again.ResourceVersion != vol.ResourceVersion {
		t.Fatal("a second pass wrote the restored volume")
	}
}

// S47: a restore waits for its snapshot's take.
func TestASharedRestoreWaitsForTheTake(t *testing.T) {
	t.Parallel()

	cli := restoreFixture(t, false, false)

	if res := restoreReconcile(t, cli); res.RequeueAfter == 0 {
		t.Fatal("a waiting restore did not look again")
	}

	if _, ok := restoredVolume(t, cli); ok {
		t.Fatal("a volume restored from a snapshot not taken yet")
	}

	cond := restoreCondition(t, cli)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != blockstoriov1alpha1.SharedRestoreReasonWaiting {
		t.Fatalf("condition: %+v", cond)
	}
}

// S22, S47: a restore the check refuses, the layer being removed, leaves
// no volume, reports Refused with the reason a door answers, and is
// tried again.
func TestASharedRestoreRefusedLeavesNoVolume(t *testing.T) {
	t.Parallel()

	cli := restoreFixture(t, true, true)

	if res := restoreReconcile(t, cli); res.RequeueAfter == 0 {
		t.Fatal("a refused restore is not tried again")
	}

	// Taken back: gone once the coordinator dropped its finalizer.
	if vol, ok := restoredVolume(t, cli); ok && vol.DeletionTimestamp.IsZero() {
		t.Fatal("the refused restore kept its volume")
	}

	cond := restoreCondition(t, cli)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != blockstoriov1alpha1.SharedRestoreReasonRefused ||
		cond.Message == "" {
		t.Fatalf("condition: %+v", cond)
	}
}

// S47: the volume controller makes no empty volume for a volume
// definition declared restored, whatever replica of it appears first.
func TestNoEmptyVolumeForARestoredVolumeDefinition(t *testing.T) {
	t.Parallel()

	cli := restoreFixture(t, false, false)
	addRestoreReplica(t, cli)

	if ensureVolume(t, cli); func() bool { _, ok := restoredVolume(t, cli); return ok }() {
		t.Fatal("the volume controller made an empty volume for a restored volume definition")
	}
}

// addRestoreReplica places pvc-2's replica on n1 in the space's pool.
func addRestoreReplica(t *testing.T, cli client.Client) {
	t.Helper()

	for _, obj := range []client.Object{
		&blockstoriov1alpha1.StoragePool{
			ObjectMeta: metav1.ObjectMeta{Name: "san.n1"},
			Spec: blockstoriov1alpha1.StoragePoolSpec{
				NodeName: "n1", PoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVMQcow2, SharedSpaceID: "san-a",
			},
		},
		&blockstoriov1alpha1.Resource{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-2.n1"},
			Spec:       blockstoriov1alpha1.ResourceSpec{ResourceDefinitionName: "pvc-2", NodeName: "n1", StoragePool: "san"},
		},
	} {
		if err := cli.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}
}

// ensureVolume runs the volume controller's pass on pvc-2's replica.
func ensureVolume(t *testing.T, cli client.Client) {
	t.Helper()

	r := &controllerpkg.SharedVolumeReconciler{Client: cli}

	_, err := r.ReconcileResource(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: "pvc-2.n1"}})
	if err != nil {
		t.Fatal(err)
	}
}

// S47: a restored volume definition is an ordinary one: when its volume
// goes later (a delete of the volume, a truncate of the definition), the
// volume controller makes an empty one, and nothing is restored again.
func TestARestoredVolumeDeletedLaterIsMadeEmpty(t *testing.T) {
	t.Parallel()

	cli := restoreFixture(t, true, false)
	addRestoreReplica(t, cli)
	restoreReconcile(t, cli)

	vol, ok := restoredVolume(t, cli)
	if !ok {
		t.Fatal("not restored")
	}

	vol.Finalizers = nil
	if err := cli.Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}

	if err := cli.Delete(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}

	ensureVolume(t, cli)
	restoreReconcile(t, cli)

	vol, ok = restoredVolume(t, cli)
	if !ok || vol.Labels[take.LabelRestoredFrom] != "" || len(vol.Spec.Chain) != 0 {
		t.Fatalf("the volume made again: %v, %+v", ok, vol)
	}
}

// S11, S47: a clone deletes its internal snapshot once restored. When
// the clone's volume goes later, the definition, its declaration gone,
// gets an empty volume, and does not turn Refused every 10 seconds for a
// snapshot that is gone.
func TestARestoreStaysDoneWhenItsSnapshotGoes(t *testing.T) {
	t.Parallel()

	cli := restoreFixture(t, true, false)
	addRestoreReplica(t, cli)
	restoreReconcile(t, cli)

	if err := cli.Delete(t.Context(), &blockstoriov1alpha1.Snapshot{ObjectMeta: metav1.ObjectMeta{Name: "pvc-1.snap1"}}); err != nil {
		t.Fatal(err)
	}

	vol, _ := restoredVolume(t, cli)
	vol.Finalizers = nil

	if err := cli.Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}

	if err := cli.Delete(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}

	ensureVolume(t, cli)

	if _, ok := restoredVolume(t, cli); !ok {
		t.Fatal("no volume made for the clone's volume definition")
	}

	if res := restoreReconcile(t, cli); res.RequeueAfter != 0 {
		t.Fatalf("a done restore was tried again: %+v", res)
	}

	if cond := restoreCondition(t, cli); cond == nil || cond.Status != metav1.ConditionTrue {
		t.Fatalf("condition after the snapshot went: %+v", cond)
	}
}

// S47: a restore into a definition whose replicas are in a pool outside
// the snapshot's space is refused.
func TestASharedRestoreIntoAnotherSpaceIsRefused(t *testing.T) {
	t.Parallel()

	cli := restoreFixture(t, true, false)

	for _, obj := range []client.Object{
		&blockstoriov1alpha1.StoragePool{
			ObjectMeta: metav1.ObjectMeta{Name: "other.n1"},
			Spec: blockstoriov1alpha1.StoragePoolSpec{
				NodeName: "n1", PoolName: "other", ProviderKind: apiv1.StoragePoolKindSharedLVMQcow2, SharedSpaceID: "san-b",
			},
		},
		&blockstoriov1alpha1.Resource{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-2.n1"},
			Spec:       blockstoriov1alpha1.ResourceSpec{ResourceDefinitionName: "pvc-2", NodeName: "n1", StoragePool: "other"},
		},
	} {
		if err := cli.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}

	restoreReconcile(t, cli)

	cond := restoreCondition(t, cli)
	if cond == nil || cond.Reason != blockstoriov1alpha1.SharedRestoreReasonRefused || !strings.Contains(cond.Message, "shared space san-b") {
		t.Fatalf("condition: %+v", cond)
	}

	if _, ok := restoredVolume(t, cli); ok {
		t.Fatal("a volume restored into another space")
	}
}
