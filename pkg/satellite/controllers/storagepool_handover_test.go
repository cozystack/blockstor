// SPDX-License-Identifier: Apache-2.0

package controllers_test

import (
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/satellite/controllers"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
	"github.com/cozystack/blockstor/pkg/storage"
)

// Q7 (stand, surge roll): while an older qsd pod does not hand volumes
// over, the qcow2 pool of the node says so, naming the volumes, with
// one Warning Event per change; the pool stays usable, since the newer
// pod serves every other volume. The condition clears when none waits.
func TestQcow2PoolReportsAStuckHandover(t *testing.T) {
	t.Parallel()

	pool := &blockstoriov1alpha1.StoragePool{
		ObjectMeta: metav1.ObjectMeta{Name: "thin.n1", Finalizers: []string{controllers.StoragePoolFinalizer}},
		Spec: blockstoriov1alpha1.StoragePoolSpec{
			NodeName: "n1", PoolName: "thin", ProviderKind: apiv1.StoragePoolKindSharedLVMQcow2, SharedSpaceID: "san-a",
			Props: map[string]string{"StorDriver/LvmVg": "san_a"},
		},
	}
	space := &blockstoriov1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
		Spec:       blockstoriov1alpha1.SharedSpaceSpec{VGName: "san_a"},
		Status:     blockstoriov1alpha1.SharedSpaceStatus{VGUUID: "vg-uuid", PVUUIDs: []string{"pv-uuid"}},
	}

	cli := fake.NewClientBuilder().WithScheme(newStoragePoolScheme(t)).
		WithStatusSubresource(&blockstoriov1alpha1.StoragePool{}).WithObjects(pool, space).Build()

	lvm := vg.NewFake()
	lvm.VGName, lvm.UUID, lvm.SizeKib = "san_a", "vg-uuid", 1<<20

	recorder := events.NewFakeRecorder(16)
	stuck := fakeVisibility{seen: supervisor.Visibility{
		Locks:   supervisor.LockHealth{Visible: true},
		Flushes: supervisor.FlushHealth{Counted: true},
		StuckHandovers: []supervisor.StuckHandover{
			{Name: "bsq-pvc-1_00000", Since: time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)},
		},
	}}

	reconcile := func(pod controllers.QSDVisibility) *metav1.Condition {
		t.Helper()

		reconciler := &controllers.StoragePoolReconciler{Client: cli, Config: controllers.Config{
			NodeName: "n1", Apply: newSatelliteReconcilerForTests(), Exec: storage.NewFakeExec(),
			SharedLVM: lvm, SharedDevices: lunDevices{"pv-uuid": "/dev/sdb"}, QSDVisibility: pod,
			Recorder: recorder,
		}}

		_, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "thin.n1"}})
		if err != nil {
			t.Fatal(err)
		}

		var got blockstoriov1alpha1.StoragePool
		_ = cli.Get(t.Context(), client.ObjectKey{Name: "thin.n1"}, &got)

		if got.Status.PoolMissing {
			t.Fatalf("a stuck handover made the pool faulty: %+v", got.Status.Conditions)
		}

		return meta.FindStatusCondition(got.Status.Conditions, controllers.StoragePoolConditionQSDHandover)
	}

	for range 2 {
		cond := reconcile(stuck)
		if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "QSDHandoverStuck" ||
			!strings.Contains(cond.Message, "bsq-pvc-1_00000") || !strings.Contains(cond.Message, "delete the older pod") {
			t.Fatalf("condition %+v", cond)
		}
	}

	if n := len(recorder.Events); n != 1 {
		t.Fatalf("%d events for one stuck handover, want 1", n)
	}

	if ev := <-recorder.Events; !strings.Contains(ev, "Warning QSDHandoverStuck") || !strings.Contains(ev, "bsq-pvc-1_00000") {
		t.Fatalf("event %q", ev)
	}

	none := stuck
	none.seen.StuckHandovers = nil

	if cond := reconcile(none); cond == nil || cond.Status != metav1.ConditionTrue {
		t.Fatalf("condition after the handover %+v", cond)
	}
}
