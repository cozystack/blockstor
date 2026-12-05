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
	"slices"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
)

func readyLayer(id string, phase blockstoriov1alpha1.SharedLayerPhase) *blockstoriov1alpha1.SharedLayer {
	return &blockstoriov1alpha1.SharedLayer{
		ObjectMeta: metav1.ObjectMeta{Name: layer.ObjectName("san-a", id), Finalizers: []string{blockstoriov1alpha1.SharedLayerFinalizer}},
		Spec:       blockstoriov1alpha1.SharedLayerSpec{SharedSpaceID: "san-a", ID: id, LVName: layer.LVName(id), VirtualSizeKib: 1 << 20},
		Status:     blockstoriov1alpha1.SharedLayerStatus{Phase: phase},
	}
}

func layerClient(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()

	return fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&blockstoriov1alpha1.SharedVolume{}, &blockstoriov1alpha1.SharedLayer{}, &blockstoriov1alpha1.Snapshot{},
			&blockstoriov1alpha1.SharedSpace{}).
		WithObjects(objs...).Build()
}

func reconcileLayer(t *testing.T, cli client.Client, id string) {
	t.Helper()

	r := &controllerpkg.SharedLayerReconciler{Client: cli, Shared: storek8s.New(cli)}

	_, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: layer.ObjectName("san-a", id)}})
	if err != nil {
		t.Fatal(err)
	}
}

func getLayer(t *testing.T, cli client.Client, id string) (blockstoriov1alpha1.SharedLayer, bool) {
	t.Helper()

	var item blockstoriov1alpha1.SharedLayer

	err := cli.Get(t.Context(), client.ObjectKey{Name: layer.ObjectName("san-a", id)}, &item)
	if apierrors.IsNotFound(err) {
		return item, false
	}

	if err != nil {
		t.Fatal(err)
	}

	return item, true
}

// S14, S22: a Ready layer that nothing references is confirmed for
// removal and asked to be deleted; its finalizer holds until the
// coordinator reports the LV removed.
func TestSharedLayerUnreferencedIsRemoved(t *testing.T) {
	t.Parallel()

	cli := layerClient(t, readyLayer("0000000a", blockstoriov1alpha1.SharedLayerPhaseReady))

	reconcileLayer(t, cli, "0000000a")

	item, ok := getLayer(t, cli, "0000000a")
	if !ok || !item.Spec.RemoveConfirmed || item.DeletionTimestamp.IsZero() {
		t.Fatalf("layer %+v", item)
	}

	reconcileLayer(t, cli, "0000000a")

	if _, ok := getLayer(t, cli, "0000000a"); !ok {
		t.Fatal("the finalizer went before the coordinator removed the LV")
	}

	meta.SetStatusCondition(&item.Status.Conditions, metav1.Condition{
		Type: coordinator.SharedLayerConditionRemoved, Status: metav1.ConditionTrue, Reason: "Removed", Message: "gone",
	})

	if err := cli.Status().Update(t.Context(), &item); err != nil {
		t.Fatal(err)
	}

	reconcileLayer(t, cli, "0000000a")

	if _, ok := getLayer(t, cli, "0000000a"); ok {
		t.Fatal("the finalizer stayed after the LV was removed")
	}
}

// A layer a chain, a snapshot or a top names stays, with its dependants
// reported; one that is not Ready yet is a take in progress and stays.
func TestSharedLayerReferencedStays(t *testing.T) {
	t.Parallel()

	vol := &blockstoriov1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-1-00000"},
		Spec: blockstoriov1alpha1.SharedVolumeSpec{
			SharedSpaceID: "san-a", ResourceDefinition: "pvc-1", Format: blockstoriov1alpha1.SharedVolumeFormatQcow2,
			Top:   &blockstoriov1alpha1.SharedVolumeTop{ID: "0000000c", LVName: layer.LVName("0000000c"), PhysicalSizeKib: 4096},
			Chain: []blockstoriov1alpha1.SharedChainEntry{{Layer: layer.ObjectName("san-a", "0000000a"), ID: "0000000a", LVName: layer.LVName("0000000a")}},
		},
	}
	snap := &blockstoriov1alpha1.Snapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-2.s1"},
		Spec: blockstoriov1alpha1.SnapshotSpec{
			ResourceDefinitionName: "pvc-2", SnapshotName: "s1",
			SharedLayers: []blockstoriov1alpha1.SnapshotSharedLayer{{VolumeNumber: 0, Layer: layer.ObjectName("san-a", "0000000b")}},
		},
	}

	cli := layerClient(t, vol, snap,
		readyLayer("0000000a", blockstoriov1alpha1.SharedLayerPhaseReady),
		readyLayer("0000000b", blockstoriov1alpha1.SharedLayerPhaseReady),
		readyLayer("0000000c", blockstoriov1alpha1.SharedLayerPhaseReady),
		readyLayer("0000000d", ""))

	for _, id := range []string{"0000000a", "0000000b", "0000000c", "0000000d"} {
		reconcileLayer(t, cli, id)

		item, ok := getLayer(t, cli, id)
		if !ok || item.Spec.Removing || item.Spec.RemoveConfirmed || !item.DeletionTimestamp.IsZero() {
			t.Errorf("%s: %+v", id, item)
		}
	}

	item, _ := getLayer(t, cli, "0000000a")
	if item.Status.Dependants.Volumes != 1 || !meta.IsStatusConditionTrue(item.Status.Conditions, blockstoriov1alpha1.SharedLayerConditionHidden) {
		t.Errorf("a: %+v", item.Status)
	}

	item, _ = getLayer(t, cli, "0000000b")
	if item.Status.Dependants.Snapshots != 1 || !meta.IsStatusConditionFalse(item.Status.Conditions, blockstoriov1alpha1.SharedLayerConditionHidden) {
		t.Errorf("b: %+v", item.Status)
	}

	if !slices.Contains(item.Finalizers, blockstoriov1alpha1.SharedLayerFinalizer) {
		t.Errorf("b lost its finalizer")
	}
}
