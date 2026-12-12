// SPDX-License-Identifier: Apache-2.0

package controller_test

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/store"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
)

func scheduleLayer(t *testing.T, cli client.Client, id string) reconcile.Result {
	t.Helper()

	r := &controllerpkg.SharedLayerReconciler{Client: cli, Shared: storek8s.New(cli), Store: storek8s.New(cli)}

	res, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: layer.ObjectName("san-a", id)}})
	if err != nil {
		t.Fatal(err)
	}

	return res
}

func mergeWaitingOf(t *testing.T, cli client.Client, id string) *metav1.Condition {
	t.Helper()

	item, _ := getLayer(t, cli, id)

	return meta.FindStatusCondition(item.Status.Conditions, blockstoriov1alpha1.SharedLayerConditionMergeWaiting)
}

// 8.2, S25: the layer controller takes the records of the merge of a
// hidden layer with one direct dependant, and says so; the merge holds
// the layer afterwards.
func TestTheLayerControllerSchedulesAMerge(t *testing.T) {
	t.Parallel()

	cli, merge := mergeWorld(t)

	scheduleLayer(t, cli, mergeBase)

	base, _ := getLayer(t, cli, mergeBase)
	if !merge.Holds(base.Spec.Merge, blockstoriov1alpha1.SharedLayerMergeRoleBase) {
		t.Fatalf("record %+v", base.Spec.Merge)
	}

	if cond := mergeWaitingOf(t, cli, mergeBase); cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "Scheduled" {
		t.Fatalf("condition %+v", cond)
	}

	scheduleLayer(t, cli, mergeBase)

	if cond := mergeWaitingOf(t, cli, mergeBase); cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "Merging" {
		t.Fatalf("condition %+v", cond)
	}
}

// 8.2: a merge that cannot start leaves MergeWaiting True with the
// reason, and the layer is looked at again; a layer with no merge to
// wait for loses the condition.
func TestTheLayerControllerSaysWhyAMergeWaits(t *testing.T) {
	t.Parallel()

	cli, _ := mergeWorld(t)

	var vol blockstoriov1alpha1.SharedVolume
	if err := cli.Get(t.Context(), client.ObjectKey{Name: store.SharedVolumeName("pvc-1", 0)}, &vol); err != nil {
		t.Fatal(err)
	}

	vol.Spec.Attach.Nodes = []string{"n1", "n2"}
	if err := cli.Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}

	res := scheduleLayer(t, cli, mergeBase)

	cond := mergeWaitingOf(t, cli, mergeBase)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != layer.WaitTwoNodes || res.RequeueAfter == 0 {
		t.Fatalf("condition %+v, result %+v", cond, res)
	}

	if base, _ := getLayer(t, cli, mergeBase); base.Spec.Merge != nil {
		t.Fatalf("records taken: %+v", base.Spec.Merge)
	}

	// A snapshot names the layer now: nothing to merge.
	snap := &blockstoriov1alpha1.Snapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-1.s1"},
		Spec: blockstoriov1alpha1.SnapshotSpec{
			ResourceDefinitionName: "pvc-1", SnapshotName: "s1",
			SharedLayers: []blockstoriov1alpha1.SnapshotSharedLayer{{Layer: layer.ObjectName("san-a", mergeBase)}},
		},
	}
	if err := cli.Create(t.Context(), snap); err != nil {
		t.Fatal(err)
	}

	scheduleLayer(t, cli, mergeBase)

	if cond = mergeWaitingOf(t, cli, mergeBase); cond != nil {
		t.Fatalf("condition %+v", cond)
	}
}

// S25: the layer controller lifts a hold past its deadline.
func TestTheLayerControllerLiftsAnExpiredHold(t *testing.T) {
	t.Parallel()

	cli, _ := mergeWorld(t)

	base, _ := getLayer(t, cli, mergeBase)
	until := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	base.Spec.MergeHold = &blockstoriov1alpha1.SharedLayerMergeHold{Reason: layer.MergeHoldHolderPending, Until: metav1.NewTime(until)}

	if err := cli.Update(t.Context(), &base); err != nil {
		t.Fatal(err)
	}

	r := &controllerpkg.SharedLayerReconciler{
		Client: cli, Shared: storek8s.New(cli), Store: storek8s.New(cli), Now: func() time.Time { return until },
	}

	_, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: base.Name}})
	if err != nil {
		t.Fatal(err)
	}

	if base, _ = getLayer(t, cli, mergeBase); base.Spec.MergeHold != nil {
		t.Fatalf("hold %+v", base.Spec.MergeHold)
	}
}
