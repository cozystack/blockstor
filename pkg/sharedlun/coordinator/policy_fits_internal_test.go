// SPDX-License-Identifier: Apache-2.0

package coordinator

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

func spacePool(kind string) *crdv1alpha1.StoragePool {
	return &crdv1alpha1.StoragePool{
		ObjectMeta: metav1.ObjectMeta{Name: "san.n1"},
		Spec:       crdv1alpha1.StoragePoolSpec{NodeName: "n1", PoolName: "san", ProviderKind: kind, SharedSpaceID: spaceID},
	}
}

// docs/shared-lun-qcow2.md 4.2, 4.3: a volume group smaller than the LV
// the smallest qcow2 volume starts with under the default policy, 508 MiB
// against more than 1 GiB, is Qcow2PolicyFits False with the numbers and
// one Warning Event, and the policy is not shrunk; once the volume group
// is large enough it is True.
func TestASpaceTooSmallForTheQcow2PolicySaysSo(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	space := initialised(lvm)
	lvm.SizeKib = 520192

	cli := newClient(t, space, spacePool("SHARED_LVM_QCOW2"))
	recorder := events.NewFakeRecorder(4)

	for range 2 {
		c := leading(t, cli, lvm)
		c.cfg.Events = recorder

		_ = c.pass(t.Context())
	}

	got := meta.FindStatusCondition(getSpace(t, cli).Status.Conditions, crdv1alpha1.SharedSpaceConditionQcow2PolicyFits)
	if got == nil || got.Status != metav1.ConditionFalse || got.Reason != "PolicyLargerThanSpace" ||
		!strings.Contains(got.Message, "the volume group has 520192 KiB") {
		t.Fatalf("Qcow2PolicyFits %+v", got)
	}

	if len(recorder.Events) != 1 {
		t.Fatalf("%d events, want one while it stays so", len(recorder.Events))
	}

	if ev := <-recorder.Events; !strings.Contains(ev, "Warning PolicyLargerThanSpace") || !strings.Contains(ev, "520192 KiB") {
		t.Fatalf("event %q", ev)
	}

	lvm.SizeKib = 8 << 20

	_ = leading(t, cli, lvm).pass(t.Context())

	if !meta.IsStatusConditionTrue(getSpace(t, cli).Status.Conditions, crdv1alpha1.SharedSpaceConditionQcow2PolicyFits) {
		t.Fatalf("not Fits on a larger volume group: %+v", getSpace(t, cli).Status.Conditions)
	}
}

// A space without a qcow2 pool is not told about the qcow2 policy.
func TestARawSpaceHasNoQcow2PolicyCondition(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	space := initialised(lvm)
	lvm.SizeKib = 520192

	cli := newClient(t, space, spacePool("SHARED_LVM"))
	recorder := events.NewFakeRecorder(4)

	c := leading(t, cli, lvm)
	c.cfg.Events = recorder

	_ = c.pass(t.Context())

	if got := meta.FindStatusCondition(getSpace(t, cli).Status.Conditions,
		crdv1alpha1.SharedSpaceConditionQcow2PolicyFits); got != nil || len(recorder.Events) != 0 {
		t.Fatalf("Qcow2PolicyFits %+v, %d events", got, len(recorder.Events))
	}
}
