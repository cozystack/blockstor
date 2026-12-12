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
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
)

// onlineTakeReconcile is takeReconcile with the replicas' reports read
// through the store, as cmd/controller wires it.
func onlineTakeReconcile(t *testing.T, cli client.Client, now time.Time) {
	t.Helper()

	r := &controllerpkg.SharedSnapshotReconciler{
		SnapshotReconciler: controllerpkg.SnapshotReconciler{Client: cli},
		Shared:             storek8s.New(cli),
		Store:              storek8s.New(cli),
		Random:             bytes.NewReader([]byte{10, 10, 10, 10, 11, 11, 11, 11}),
		Now:                func() time.Time { return now },
	}

	_, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: "pvc-1.snap1"}})
	if err != nil {
		t.Fatal(err)
	}
}

// writerReports writes the writer replica's report of the volume.
func writerReports(t *testing.T, cli client.Client, epoch int64, top string) {
	t.Helper()

	var res blockstoriov1alpha1.Resource
	if err := cli.Get(t.Context(), client.ObjectKey{Name: "pvc-1.n1"}, &res); err != nil {
		t.Fatal(err)
	}

	res.Status.Shared = []blockstoriov1alpha1.ResourceSharedStatus{{
		VolumeNumber: 0, ObservedEpoch: epoch, State: blockstoriov1alpha1.ResourceSharedStateActive,
		ImageOpenEpoch: &epoch, TopID: top,
	}}
	// The fixture has no status subresource for replicas.
	if err := cli.Update(t.Context(), &res); err != nil {
		t.Fatal(err)
	}
}

// 5.2, S23 over the controller: an online take switches the chain and
// waits until the writer's report, read through the store's replicas
// (door.Reports), says it runs the new top at the new epoch; only then
// is the snapshot SUCCESSFUL.
func TestSharedSnapshotOnlineWaitsForTheWritersReport(t *testing.T) {
	t.Parallel()

	cli := takeFixture(t, func(v *blockstoriov1alpha1.SharedVolume) {
		v.Spec.Attach = blockstoriov1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"n1"}, WriterNode: "n1"}
	})

	node := &blockstoriov1alpha1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1"}}
	res := &blockstoriov1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-1.n1"},
		Spec:       blockstoriov1alpha1.ResourceSpec{ResourceDefinitionName: "pvc-1", NodeName: "n1", StoragePool: "san"},
	}

	for _, obj := range []client.Object{node, res} {
		if err := cli.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}

	writerReports(t, cli, 3, takeTop)
	onlineTakeReconcile(t, cli, takeStart)

	vol := takeVolume(t, cli)
	vol.Status.NextTop = &blockstoriov1alpha1.SharedVolumeTopStatus{ID: takeNext, LVUUID: "u", PhysicalSizeKib: 4096}

	if err := cli.Status().Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}

	onlineTakeReconcile(t, cli, takeStart.Add(time.Second))

	vol = takeVolume(t, cli)
	if vol.Spec.Top.ID != takeNext || vol.Spec.Attach.Epoch != 4 {
		t.Fatalf("the chain was not switched: %+v", vol.Spec)
	}

	// The writer still reports the old top at the old epoch.
	onlineTakeReconcile(t, cli, takeStart.Add(2*time.Second))

	if snap := takeSnapshot(t, cli); slices.Contains(snap.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagSuccessful) {
		t.Fatal("the snapshot was taken before the writer reported the switch")
	}

	writerReports(t, cli, 4, takeNext)
	onlineTakeReconcile(t, cli, takeStart.Add(3*time.Second))

	if snap := takeSnapshot(t, cli); !slices.Contains(snap.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagSuccessful) {
		t.Fatalf("the snapshot is not taken after the writer's report: %+v", snap.Status)
	}
}

// settleLayer runs the layer reconciler as cmd/controller wires it.
func settleLayer(t *testing.T, cli client.Client, name string) reconcile.Result {
	t.Helper()

	r := &controllerpkg.SharedLayerReconciler{Client: cli, Shared: storek8s.New(cli), Store: storek8s.New(cli)}

	res, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: name}})
	if err != nil {
		t.Fatal(err)
	}

	return res
}

// 5.2, step 5: a take that reaches its deadline after the switch, while
// the writer still reports the old top, fails and leaves the old top's
// layer not Ready. The layer controller makes it Ready once the writer
// reports the new top, and not before: until then the writer may still
// write it.
func TestSharedLayerAFailedTakeLeftIsSettled(t *testing.T) {
	t.Parallel()

	cli := takeFixture(t, func(v *blockstoriov1alpha1.SharedVolume) {
		v.Spec.Attach = blockstoriov1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"n1"}, WriterNode: "n1"}
	})

	node := &blockstoriov1alpha1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1"}}
	res := &blockstoriov1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-1.n1"},
		Spec:       blockstoriov1alpha1.ResourceSpec{ResourceDefinitionName: "pvc-1", NodeName: "n1", StoragePool: "san"},
	}

	for _, obj := range []client.Object{node, res} {
		if err := cli.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}

	writerReports(t, cli, 3, takeTop)
	onlineTakeReconcile(t, cli, takeStart)

	vol := takeVolume(t, cli)
	vol.Status.NextTop = &blockstoriov1alpha1.SharedVolumeTopStatus{ID: takeNext, LVUUID: "u", PhysicalSizeKib: 4096}

	if err := cli.Status().Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}

	onlineTakeReconcile(t, cli, takeStart.Add(time.Second))
	onlineTakeReconcile(t, cli, takeStart.Add(time.Hour))

	if snap := takeSnapshot(t, cli); !slices.Contains(snap.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagFailed) {
		t.Fatalf("the take past its deadline did not fail: %+v", snap.Status)
	}

	vol = takeVolume(t, cli)
	if n := len(vol.Spec.Chain); n != 1 || vol.Spec.Top.ID != takeNext || vol.Spec.NextTop != nil {
		t.Fatalf("the switch did not stay: %+v", vol.Spec)
	}

	frozen := vol.Spec.Chain[0].Layer
	phase := func() blockstoriov1alpha1.SharedLayerPhase {
		var item blockstoriov1alpha1.SharedLayer
		if err := cli.Get(t.Context(), client.ObjectKey{Name: frozen}, &item); err != nil {
			t.Fatal(err)
		}

		return item.Status.Phase
	}

	if p := phase(); p == blockstoriov1alpha1.SharedLayerPhaseReady {
		t.Fatal("the failed take made its layer Ready")
	}

	if res := settleLayer(t, cli, frozen); res.RequeueAfter == 0 || phase() == blockstoriov1alpha1.SharedLayerPhaseReady {
		t.Fatalf("a layer the writer may still write was settled: %+v, %s", res, phase())
	}

	writerReports(t, cli, 4, takeNext)

	if res := settleLayer(t, cli, frozen); res.RequeueAfter != 0 || phase() != blockstoriov1alpha1.SharedLayerPhaseReady {
		t.Fatalf("the layer was not settled after the writer's report: %+v, %s", res, phase())
	}
}
