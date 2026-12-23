// SPDX-License-Identifier: Apache-2.0

package controller_test

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/store"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
)

const (
	mergeBase = "0000000b"
	mergeTop  = "0000000c"
)

// mergeFixture is mergeWorld with the records of a commit of C into B
// taken.
func mergeFixture(t *testing.T) (client.Client, *layer.Merge) {
	t.Helper()

	cli, merge := mergeWorld(t)

	if err := layer.TakeRecords(t.Context(), storek8s.New(cli), merge); err != nil {
		t.Fatal(err)
	}

	return cli, merge
}

// mergeWorld is volume pvc-1 over B and C, written on n1 alone at epoch
// 3, on a space with room whose fence is enforced, and the commit of C
// into B its layers allow.
func mergeWorld(t *testing.T) (client.Client, *layer.Merge) {
	t.Helper()

	base := readyLayer(mergeBase, blockstoriov1alpha1.SharedLayerPhaseReady)
	top := readyLayer(mergeTop, blockstoriov1alpha1.SharedLayerPhaseReady)
	top.Spec.Backing = base.Name

	cli := takeFixture(t, func(v *blockstoriov1alpha1.SharedVolume) {
		v.Spec.Attach = blockstoriov1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"n1"}, WriterNode: "n1"}
		v.Spec.Chain = []blockstoriov1alpha1.SharedChainEntry{
			{Layer: base.Name, ID: mergeBase, LVName: layer.LVName(mergeBase)},
			{Layer: top.Name, ID: mergeTop, LVName: layer.LVName(mergeTop)},
		}
	})

	var space blockstoriov1alpha1.SharedSpace
	if err := cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, &space); err != nil {
		t.Fatal(err)
	}

	space.Spec.ReservationsEnforced = true

	objs := []client.Object{
		base, top, &blockstoriov1alpha1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1"}},
		&blockstoriov1alpha1.Resource{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-1.n1"},
			Spec:       blockstoriov1alpha1.ResourceSpec{ResourceDefinitionName: "pvc-1", NodeName: "n1", StoragePool: "san"},
		},
	}

	if err := cli.Update(t.Context(), &space); err != nil {
		t.Fatal(err)
	}

	for _, obj := range objs {
		if err := cli.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}

	space.Status.TotalCapacity, space.Status.FreeCapacity = 1<<30, 1<<29

	if err := cli.Status().Update(t.Context(), &space); err != nil {
		t.Fatal(err)
	}

	merge := &layer.Merge{
		Volume: store.SharedVolumeName("pvc-1", 0), Node: "n1", Epoch: 3, Kind: blockstoriov1alpha1.SharedVolumeMergeCommit,
		Layer: base.Name, Into: top.Name,
	}

	return cli, merge
}

func reconcileMerge(t *testing.T, cli client.Client) reconcile.Result {
	t.Helper()

	r := &controllerpkg.SharedMergeReconciler{Client: cli, Shared: storek8s.New(cli), Store: storek8s.New(cli)}

	res, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: store.SharedVolumeName("pvc-1", 0)}})
	if err != nil {
		t.Fatal(err)
	}

	return res
}

func mergeLayer(t *testing.T, cli client.Client, id string) blockstoriov1alpha1.SharedLayer {
	t.Helper()

	var item blockstoriov1alpha1.SharedLayer
	if err := cli.Get(t.Context(), client.ObjectKey{Name: layer.ObjectName("san-a", id)}, &item); err != nil {
		t.Fatal(err)
	}

	return item
}

func mergeLayerStatus(t *testing.T, cli client.Client, id string, mutate func(*blockstoriov1alpha1.SharedLayerStatus)) {
	t.Helper()

	item := mergeLayer(t, cli, id)
	mutate(&item.Status)

	if err := cli.Status().Update(t.Context(), &item); err != nil {
		t.Fatal(err)
	}
}

// S25 over the controller: the records are re-checked and marked, the
// volume's spec.merge is written once the coordinator recorded rw on the
// base, and after a cancel the records go only once the writer reported
// the cancel's epoch and the base's growth closed.
func TestSharedMergeRunsTheFlowOfACommit(t *testing.T) {
	t.Parallel()

	cli, _ := mergeFixture(t)
	writerReports(t, cli, 3, takeTop)

	reconcileMerge(t, cli)

	if rec := mergeLayer(t, cli, mergeBase).Spec.Merge; rec == nil || !rec.Rechecked {
		t.Fatalf("base record %+v", rec)
	}

	if res := reconcileMerge(t, cli); res.RequeueAfter == 0 || takeVolume(t, cli).Spec.Merge != nil {
		t.Fatalf("started before the permissions: %+v, %+v", res, takeVolume(t, cli).Spec.Merge)
	}

	mergeLayerStatus(t, cli, mergeBase, func(s *blockstoriov1alpha1.SharedLayerStatus) {
		s.Permission = blockstoriov1alpha1.SharedLayerPermissionReadWrite
	})

	// 8.2, before the job: no spec.merge until the base is extended to
	// the writer's estimate.
	if res := reconcileMerge(t, cli); res.RequeueAfter == 0 || takeVolume(t, cli).Spec.Merge != nil {
		t.Fatalf("started without an estimate: %+v", res)
	}

	estimateReport(t, cli, 3, 8192)

	if reconcileMerge(t, cli); takeVolume(t, cli).Spec.Merge != nil {
		t.Fatal("started before the base was extended")
	}

	mergeLayerStatus(t, cli, mergeBase, func(s *blockstoriov1alpha1.SharedLayerStatus) { s.PhysicalSizeKib = 8192 })
	reconcileMerge(t, cli)

	vol := takeVolume(t, cli)
	if vol.Spec.Merge == nil || vol.Spec.Merge.Layer != mergeBase || vol.Spec.Merge.Into != mergeTop || vol.Spec.Attach.Epoch != 4 {
		t.Fatalf("volume %+v", vol.Spec)
	}

	if err := layer.CancelMerge(t.Context(), storek8s.New(cli), vol.Name); err != nil {
		t.Fatal(err)
	}

	writerReports(t, cli, 4, takeTop)
	reconcileMerge(t, cli)

	if mergeLayer(t, cli, mergeBase).Spec.Merge.CloseGrowth {
		t.Fatal("the growth was asked closed before the writer saw the cancel")
	}

	writerReports(t, cli, 5, takeTop)
	reconcileMerge(t, cli)

	if !mergeLayer(t, cli, mergeBase).Spec.Merge.CloseGrowth {
		t.Fatal("the growth was not asked closed")
	}

	mergeLayerStatus(t, cli, mergeBase, func(s *blockstoriov1alpha1.SharedLayerStatus) { s.GrowthClosedEpoch = 3 })

	if res := reconcileMerge(t, cli); res.RequeueAfter == 0 {
		t.Fatalf("result %+v", res)
	}

	if mergeLayer(t, cli, mergeBase).Spec.Merge != nil || mergeLayer(t, cli, mergeTop).Spec.Merge != nil {
		t.Fatal("records left")
	}

	if res := reconcileMerge(t, cli); res.RequeueAfter != 0 {
		t.Fatalf("a volume without records is requeued: %+v", res)
	}
}

// 8.2 over the controller: the writer's report of the job, read
// through the store's replicas, carries Done to the flow, which records
// the result: the volume's chain drops C and spec.merge goes.
func TestSharedMergeRecordsTheResultOfACommit(t *testing.T) {
	t.Parallel()

	cli, _ := mergeFixture(t)
	writerReports(t, cli, 3, takeTop)
	reconcileMerge(t, cli)

	mergeLayerStatus(t, cli, mergeBase, func(s *blockstoriov1alpha1.SharedLayerStatus) {
		s.Permission = blockstoriov1alpha1.SharedLayerPermissionReadWrite
		s.PhysicalSizeKib = 8192
	})
	estimateReport(t, cli, 3, 8192)
	reconcileMerge(t, cli)

	if takeVolume(t, cli).Spec.Merge == nil {
		t.Fatal("not started")
	}

	var res blockstoriov1alpha1.Resource
	if err := cli.Get(t.Context(), client.ObjectKey{Name: "pvc-1.n1"}, &res); err != nil {
		t.Fatal(err)
	}

	res.Status.Shared[0].ObservedEpoch = 4
	res.Status.Shared[0].Merge = &blockstoriov1alpha1.ResourceSharedMerge{
		Kind: blockstoriov1alpha1.SharedVolumeMergeCommit, Layer: mergeBase, Into: mergeTop,
		State: blockstoriov1alpha1.ResourceSharedMergeDone,
	}

	if err := cli.Update(t.Context(), &res); err != nil {
		t.Fatal(err)
	}

	reconcileMerge(t, cli)

	vol := takeVolume(t, cli)
	if vol.Spec.Merge != nil || len(vol.Spec.Chain) != 1 || vol.Spec.Chain[0].ID != mergeBase {
		t.Fatalf("volume %+v", vol.Spec)
	}
}

// S25 over the controller: the records of a volume that is gone are
// closed without any report.
func TestSharedMergeClosesTheRecordsOfAGoneVolume(t *testing.T) {
	t.Parallel()

	cli, _ := mergeFixture(t)
	vol := takeVolume(t, cli)

	if err := cli.Delete(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}

	reconcileMerge(t, cli)

	if !mergeLayer(t, cli, mergeBase).Spec.Merge.CloseGrowth {
		t.Fatal("the growth of a gone volume's base was not asked closed")
	}
}

// Review r2 N2, 8.2 over the controller: a commit whose base is not
// extended within the bound is held off, and its records go, so a
// snapshot or a join of the volume does not wait on it.
func TestSharedMergeBoundsTheWaitForAnExtension(t *testing.T) {
	t.Parallel()

	cli, _ := mergeFixture(t)
	writerReports(t, cli, 3, takeTop)

	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	r := &controllerpkg.SharedMergeReconciler{
		Client: cli, Shared: storek8s.New(cli), Store: storek8s.New(cli), Now: func() time.Time { return now },
	}
	req := reconcile.Request{NamespacedName: client.ObjectKey{Name: store.SharedVolumeName("pvc-1", 0)}}

	reconcileWith := func() {
		t.Helper()

		if _, err := r.Reconcile(t.Context(), req); err != nil {
			t.Fatal(err)
		}
	}

	reconcileWith()
	mergeLayerStatus(t, cli, mergeBase, func(s *blockstoriov1alpha1.SharedLayerStatus) {
		s.Permission = blockstoriov1alpha1.SharedLayerPermissionReadWrite
	})

	reconcileWith()

	now = now.Add(layer.ExtensionWait - time.Second)
	reconcileWith()

	if hold := mergeLayer(t, cli, mergeBase).Spec.MergeHold; hold != nil {
		t.Fatalf("held before the bound: %+v", hold)
	}

	now = now.Add(time.Second)
	reconcileWith()

	hold := mergeLayer(t, cli, mergeBase).Spec.MergeHold
	if hold == nil || hold.Reason != layer.MergeHoldExtensionTimedOut {
		t.Fatalf("hold %+v", hold)
	}

	reconcileWith()

	if !mergeLayer(t, cli, mergeBase).Spec.Merge.CloseGrowth || takeVolume(t, cli).Spec.Merge != nil {
		t.Fatal("the held commit's records were not closed")
	}
}

// estimateReport adds the writer's estimate for the merge's base to its
// report at epoch (8.2, before the job).
func estimateReport(t *testing.T, cli client.Client, epoch, kib int64) {
	t.Helper()

	var res blockstoriov1alpha1.Resource
	if err := cli.Get(t.Context(), client.ObjectKey{Name: "pvc-1.n1"}, &res); err != nil {
		t.Fatal(err)
	}

	res.Status.Shared[0].ObservedEpoch = epoch
	res.Status.Shared[0].Layers = []blockstoriov1alpha1.ResourceSharedLayerStatus{{ID: mergeBase, RequestedPhysicalSizeKib: kib}}

	if err := cli.Update(t.Context(), &res); err != nil {
		t.Fatal(err)
	}
}

// mergeAbove is the frozen layer above C in mergeDeepWorld.
const mergeAbove = "0000000d"

// mergeDeepWorld is mergeWorld with a frozen D over C in the volume's
// chain: the commit of C into B is an intermediate one, with D as O.
func mergeDeepWorld(t *testing.T) (client.Client, *layer.Merge) {
	t.Helper()

	cli, merge := mergeWorld(t)

	above := readyLayer(mergeAbove, blockstoriov1alpha1.SharedLayerPhaseReady)
	above.Spec.Backing = merge.Into

	if err := cli.Create(t.Context(), above); err != nil {
		t.Fatal(err)
	}

	vol := takeVolume(t, cli)
	vol.Spec.Chain = append(vol.Spec.Chain, blockstoriov1alpha1.SharedChainEntry{
		Layer: above.Name, ID: mergeAbove, LVName: layer.LVName(mergeAbove),
	})

	if err := cli.Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}

	merge.Above = above.Name

	return cli, merge
}

// S25 over the controller, stand run Z5: a pass that finds only the
// base's record of an intermediate commit, the scheduler not having
// written the others yet, takes them, re-checks, and writes the volume's
// spec.merge with B as the layer and C as into, rather than clearing a
// merge it took for a failed one.
func TestSharedMergeCompletesTheRecordsOfACommit(t *testing.T) {
	t.Parallel()

	cli, merge := mergeDeepWorld(t)
	writerReports(t, cli, 3, takeTop)

	base := mergeLayer(t, cli, mergeBase)
	base.Spec.Merge = &blockstoriov1alpha1.SharedLayerMerge{
		Volume: merge.Volume, Node: merge.Node, Epoch: merge.Epoch, Role: blockstoriov1alpha1.SharedLayerMergeRoleBase,
	}

	if err := cli.Update(t.Context(), &base); err != nil {
		t.Fatal(err)
	}

	reconcileMerge(t, cli)

	for _, rec := range merge.Records() {
		got := mergeLayer(t, cli, rec.Layer[len(rec.Layer)-8:]).Spec.Merge
		if !merge.Holds(got, rec.Role) || !got.Rechecked {
			t.Fatalf("the record on %s: %+v", rec.Layer, got)
		}
	}

	for _, id := range []string{mergeBase, mergeAbove} {
		mergeLayerStatus(t, cli, id, func(s *blockstoriov1alpha1.SharedLayerStatus) {
			s.Permission = blockstoriov1alpha1.SharedLayerPermissionReadWrite
			s.PhysicalSizeKib = 8192
		})
	}

	estimateReport(t, cli, 3, 8192)
	reconcileMerge(t, cli)

	vol := takeVolume(t, cli)
	if vol.Spec.Merge == nil || vol.Spec.Merge.Kind != blockstoriov1alpha1.SharedVolumeMergeCommit ||
		vol.Spec.Merge.Layer != mergeBase || vol.Spec.Merge.Into != mergeTop || vol.Spec.Attach.Epoch != 4 {
		t.Fatalf("volume %+v", vol.Spec)
	}
}
