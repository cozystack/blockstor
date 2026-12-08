// SPDX-License-Identifier: Apache-2.0

package controller_test

import (
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
)

// layerPass runs the layer reconciler on the layer name at now, as
// cmd/controller wires it: it settles a layer and schedules its merge.
func layerPass(t *testing.T, cli client.Client, name string, now time.Time) {
	t.Helper()

	r := &controllerpkg.SharedLayerReconciler{
		Client: cli, Shared: storek8s.New(cli), Store: storek8s.New(cli), Now: func() time.Time { return now },
	}

	_, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: name}})
	if err != nil {
		t.Fatal(err)
	}
}

// Stand Z1 defect 1 (5.2, S25): once the writer runs the new top, the
// layer it froze is Ready and hidden until the snapshot names it, a
// stream's layer by 8.2. The layer controller passes over it before the
// take's next pass and takes no merge of it: the take holds it. The
// take then names it and releases it.
func TestSharedSnapshotHoldsItsLayerOffTheMergePlanner(t *testing.T) {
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

	var space blockstoriov1alpha1.SharedSpace
	if err := cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, &space); err != nil {
		t.Fatal(err)
	}

	// Room for any merge: the stream is not held off by space.
	space.Status.TotalCapacity, space.Status.FreeCapacity = 1<<30, 1<<29
	if err := cli.Status().Update(t.Context(), &space); err != nil {
		t.Fatal(err)
	}

	writerReports(t, cli, 3, takeTop)
	onlineTakeReconcile(t, cli, takeStart)

	vol := takeVolume(t, cli)
	vol.Status.NextTop = &blockstoriov1alpha1.SharedVolumeTopStatus{ID: takeNext, LVUUID: "u", PhysicalSizeKib: 4096}

	if err := cli.Status().Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}

	onlineTakeReconcile(t, cli, takeStart.Add(time.Second))

	// The writer switched; the layer controller runs before the take.
	writerReports(t, cli, 4, takeNext)

	frozen := layer.ObjectName("san-a", takeTop)
	layerPass(t, cli, frozen, takeStart.Add(2*time.Second))
	layerPass(t, cli, frozen, takeStart.Add(3*time.Second))

	item, _ := getLayer(t, cli, takeTop)
	if item.Spec.Merge != nil || item.Status.Phase != blockstoriov1alpha1.SharedLayerPhaseReady {
		t.Fatalf("the layer of a take in progress: merge %+v, phase %s", item.Spec.Merge, item.Status.Phase)
	}

	if cond := mergeWaitingOf(t, cli, takeTop); cond == nil || cond.Reason != layer.MergeHoldTakePending {
		t.Fatalf("condition %+v", cond)
	}

	onlineTakeReconcile(t, cli, takeStart.Add(4*time.Second))

	snap := takeSnapshot(t, cli)
	if !slices.Contains(snap.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagSuccessful) ||
		len(snap.Spec.SharedLayers) != 1 || snap.Spec.SharedLayers[0].Layer != frozen {
		t.Fatalf("the snapshot: %+v, %+v", snap.Spec.SharedLayers, snap.Status)
	}

	if item, _ = getLayer(t, cli, takeTop); item.Spec.MergeHold != nil {
		t.Fatalf("the take did not release its layer: %+v", item.Spec.MergeHold)
	}
}

// S25: a take that fails releases the layer it held, so the merge of
// the hidden layer it leaves is planned at once rather than after the
// hold.
func TestAFailedSharedSnapshotReleasesItsLayer(t *testing.T) {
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

	if item, _ := getLayer(t, cli, takeTop); item.Spec.MergeHold == nil ||
		item.Spec.MergeHold.Reason != layer.MergeHoldTakePending ||
		!item.Spec.MergeHold.Until.After(takeStart.Add(2*time.Minute)) {
		t.Fatalf("the layer is not held for the take's life: %+v", item.Spec.MergeHold)
	}

	// The writer never reports the switch: the take fails at its
	// deadline.
	onlineTakeReconcile(t, cli, takeStart.Add(take.HoldFor-time.Second))

	if snap := takeSnapshot(t, cli); !slices.Contains(snap.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagFailed) {
		t.Fatalf("the take did not fail: %+v", snap.Status)
	}

	if item, _ := getLayer(t, cli, takeTop); item.Spec.MergeHold != nil {
		t.Fatalf("the failed take did not release its layer: %+v", item.Spec.MergeHold)
	}
}

// S22, S25: a merge record the snapshot's check finds on its layer, one
// a planner took from a cache that had not seen the hold yet, does not
// fail the take: the name is taken back, the merge cancelled, and the
// take names the layer once the record is gone.
func TestSharedSnapshotWaitsOutARecordOnItsLayer(t *testing.T) {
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
	writerReports(t, cli, 4, takeNext)

	item, _ := getLayer(t, cli, takeTop)
	item.Spec.Merge = &blockstoriov1alpha1.SharedLayerMerge{
		Volume: vol.Name, Node: "n1", Epoch: 4, Role: blockstoriov1alpha1.SharedLayerMergeRoleStreamed,
	}

	if err := cli.Update(t.Context(), &item); err != nil {
		t.Fatal(err)
	}

	onlineTakeReconcile(t, cli, takeStart.Add(2*time.Second))

	snap := takeSnapshot(t, cli)
	if len(snap.Status.Flags) != 0 || len(snap.Spec.SharedLayers) != 0 {
		t.Fatalf("the take did not wait for the record: %+v, %+v", snap.Spec.SharedLayers, snap.Status)
	}

	item, _ = getLayer(t, cli, takeTop)
	item.Spec.Merge = nil

	if err := cli.Update(t.Context(), &item); err != nil {
		t.Fatal(err)
	}

	onlineTakeReconcile(t, cli, takeStart.Add(3*time.Second))

	if snap = takeSnapshot(t, cli); !slices.Contains(snap.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagSuccessful) {
		t.Fatalf("the take did not complete once the record went: %+v", snap.Status)
	}
}
