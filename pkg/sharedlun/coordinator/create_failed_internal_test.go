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

// X1: a create whose lvcreate fails for lack of space leaves the volume
// with a reason: Created False InsufficientSpace naming the sizes, and
// one Warning Event while the failure stays the same.
func TestACreateWithoutSpaceSaysSo(t *testing.T) {
	t.Parallel()

	const name = "pvc-no-space"

	lvm := vg.NewFake()
	space := initialised(lvm)
	lvm.SizeKib = 1024
	lvm.Fail = map[string]bool{"lvcreate": true}

	vol := volume(name, func(v *crdv1alpha1.SharedVolume) { v.Spec.PhysicalSizeKib = 8192 })

	cli := newClient(t, space, vol)
	recorder := events.NewFakeRecorder(4)

	for range 2 {
		c := leading(t, cli, lvm)
		c.cfg.Events = recorder

		_ = c.pass(t.Context())
	}

	got := meta.FindStatusCondition(getVolume(t, cli, name).Status.Conditions, crdv1alpha1.SharedVolumeConditionCreated)
	if got == nil || got.Status != metav1.ConditionFalse || got.Reason != ReasonInsufficientSpace ||
		!strings.Contains(got.Message, "needs 8192 KiB") {
		t.Fatalf("Created %+v", got)
	}

	if len(recorder.Events) != 1 {
		t.Fatalf("%d events, want one for an unchanged failure", len(recorder.Events))
	}

	if ev := <-recorder.Events; !strings.Contains(ev, EventCreateFailed) || !strings.Contains(ev, ReasonInsufficientSpace) {
		t.Fatalf("event %q", ev)
	}
}

// A create that fails with room in the volume group names the failure,
// not the space.
func TestACreateThatFailsOtherwiseSaysWhy(t *testing.T) {
	t.Parallel()

	const name = "pvc-create-fails"

	lvm := vg.NewFake()
	space := initialised(lvm)
	lvm.SizeKib = 1 << 30
	lvm.Fail = map[string]bool{"lvcreate": true}

	cli := newClient(t, space, volume(name, func(v *crdv1alpha1.SharedVolume) { v.Spec.PhysicalSizeKib = 8192 }))

	_ = leading(t, cli, lvm).pass(t.Context())

	got := meta.FindStatusCondition(getVolume(t, cli, name).Status.Conditions, crdv1alpha1.SharedVolumeConditionCreated)
	if got == nil || got.Status != metav1.ConditionFalse || got.Reason != "LVCreateFailed" {
		t.Fatalf("Created %+v", got)
	}
}

// QN5 reserves no space for writers: a create that goes through while a
// writer of the space waits for room to extend says so in an Event.
func TestACreateBesideAStarvedWriterIsRecorded(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	space := initialised(lvm)

	starved := volume("pvc-writer", func(v *crdv1alpha1.SharedVolume) { v.Spec.PhysicalSizeKib = 4096 })
	starved.Status.Phase = crdv1alpha1.SharedVolumePhaseReady
	starved.Status.Conditions = []metav1.Condition{{
		Type: crdv1alpha1.SharedVolumeConditionExtendFailed, Status: metav1.ConditionTrue,
		Reason: "LVExtendFailed", Message: "lvextend failed", LastTransitionTime: metav1.Now(),
	}}
	lvm.SetLV(&vg.LVInfo{Name: "pvc-writer_00000", UUID: "u", SizeKib: 4096})

	cli := newClient(t, space, starved, volume("pvc-new", func(v *crdv1alpha1.SharedVolume) { v.Spec.PhysicalSizeKib = 8192 }))
	recorder := events.NewFakeRecorder(4)

	c := leading(t, cli, lvm)
	c.cfg.Events = recorder

	_ = c.pass(t.Context())

	found := false

	for len(recorder.Events) > 0 {
		ev := <-recorder.Events
		found = found || (strings.Contains(ev, EventSpaceTaken) && strings.Contains(ev, "pvc-writer"))
	}

	if !found {
		t.Fatal("no Event for a create beside a starved writer")
	}
}

// A create with no writer waiting for room records no such Event.
func TestACreateWithoutAStarvedWriterIsQuiet(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	space := initialised(lvm)

	writer := volume("pvc-writer", func(v *crdv1alpha1.SharedVolume) { v.Spec.PhysicalSizeKib = 4096 })
	writer.Status.Phase = crdv1alpha1.SharedVolumePhaseReady
	lvm.SetLV(&vg.LVInfo{Name: "pvc-writer_00000", UUID: "u", SizeKib: 4096})

	cli := newClient(t, space, writer, volume("pvc-new", func(v *crdv1alpha1.SharedVolume) { v.Spec.PhysicalSizeKib = 8192 }))
	recorder := events.NewFakeRecorder(4)

	c := leading(t, cli, lvm)
	c.cfg.Events = recorder

	_ = c.pass(t.Context())

	for len(recorder.Events) > 0 {
		if ev := <-recorder.Events; strings.Contains(ev, EventSpaceTaken) {
			t.Fatalf("event %q without a starved writer", ev)
		}
	}
}
