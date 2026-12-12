// SPDX-License-Identifier: Apache-2.0

package coordinator

import (
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/go-logr/logr/funcr"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// docs/shared-lun-qcow2.md 7.4: an extension that fails sets
// ExtendFailed on the volume with one Warning Event and counts every
// failure; the condition clears once a pass gets the space.
func TestExtendFailedIsReportedAndCleared(t *testing.T) {
	t.Parallel()

	const name = "pvc-extend-failed"

	lvm := vg.NewFake()
	space := initialised(lvm)
	lvm.SetLV(&vg.LVInfo{Name: name + "_00000", UUID: "u", SizeKib: 4096})
	lvm.Fail = map[string]bool{"lvextend": true}

	vol := volume(name, func(v *crdv1alpha1.SharedVolume) { v.Spec.PhysicalSizeKib = 8192 })
	vol.Status.Phase = crdv1alpha1.SharedVolumePhaseReady

	cli := newClient(t, space, vol)
	recorder := events.NewFakeRecorder(4)
	before := extendFailuresOf(t, name)

	for range 2 {
		c := leading(t, cli, lvm)
		c.cfg.Events = recorder

		_ = c.pass(t.Context())
	}

	got := meta.FindStatusCondition(getVolume(t, cli, name).Status.Conditions, crdv1alpha1.SharedVolumeConditionExtendFailed)
	if got == nil || got.Status != metav1.ConditionTrue || got.Reason != "LVExtendFailed" || !strings.Contains(got.Message, "lvextend") {
		t.Fatalf("ExtendFailed %+v", got)
	}

	if n := extendFailuresOf(t, name) - before; n != 2 {
		t.Fatalf("counted %v failures, want 2", n)
	}

	if len(recorder.Events) != 1 {
		t.Fatalf("%d events, want one for an unchanged failure", len(recorder.Events))
	}

	if ev := <-recorder.Events; !strings.Contains(ev, EventExtendFailed) || !strings.HasPrefix(ev, "Warning") {
		t.Fatalf("event %q", ev)
	}

	// The operator adds a PV: the extension goes through.
	lvm.Fail = nil

	_ = leading(t, cli, lvm).pass(t.Context())

	got = meta.FindStatusCondition(getVolume(t, cli, name).Status.Conditions, crdv1alpha1.SharedVolumeConditionExtendFailed)
	if got == nil || got.Status != metav1.ConditionFalse || got.Reason != "Extended" {
		t.Fatalf("ExtendFailed after the extension %+v", got)
	}

	if lv, _ := lvm.LV(name + "_00000"); lv.SizeKib != 8192 {
		t.Fatalf("lv %+v", lv)
	}
}

// A volume whose extension never failed carries no ExtendFailed.
func TestExtendWithoutFailureAddsNoCondition(t *testing.T) {
	t.Parallel()

	const name = "pvc-extend-ok"

	lvm := vg.NewFake()
	space := initialised(lvm)
	lvm.SetLV(&vg.LVInfo{Name: name + "_00000", UUID: "u", SizeKib: 4096})

	vol := volume(name, func(v *crdv1alpha1.SharedVolume) { v.Spec.PhysicalSizeKib = 8192 })
	vol.Status.Phase = crdv1alpha1.SharedVolumePhaseReady

	cli := newClient(t, space, vol)

	_ = leading(t, cli, lvm).pass(t.Context())

	if got := meta.FindStatusCondition(getVolume(t, cli, name).Status.Conditions,
		crdv1alpha1.SharedVolumeConditionExtendFailed); got != nil {
		t.Fatalf("ExtendFailed %+v", got)
	}
}

// extendFailuresOf reads blockstor_shared_volume_extend_failures_total
// of volume from the registry the satellite serves.
func extendFailuresOf(t *testing.T, volume string) float64 {
	t.Helper()

	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}

	for _, family := range families {
		if family.GetName() != "blockstor_shared_volume_extend_failures_total" {
			continue
		}

		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "volume" && label.GetValue() == volume {
					return metric.GetCounter().GetValue()
				}
			}
		}
	}

	return 0
}

// An ExtendFailed whose request went away, a writer that detached,
// clears although the LV and its recorded size did not change.
func TestExtendFailedClearsWhenTheRequestGoes(t *testing.T) {
	t.Parallel()

	const name = "pvc-extend-gone"

	lvm := vg.NewFake()
	space := initialised(lvm)
	lvm.SetLV(&vg.LVInfo{Name: name + "_00000", UUID: "u", SizeKib: 4096})
	lvm.Fail = map[string]bool{"lvextend": true}

	vol := volume(name, func(v *crdv1alpha1.SharedVolume) { v.Spec.Format = crdv1alpha1.SharedVolumeFormatQcow2 })
	vol.Status.Phase = crdv1alpha1.SharedVolumePhaseReady
	vol.Status.PhysicalSizeKib = 4096
	vol.Status.Conditions = []metav1.Condition{{
		Type: crdv1alpha1.SharedVolumeConditionImageFull, Status: metav1.ConditionFalse, Reason: "Room",
		LastTransitionTime: metav1.Now(),
	}}

	writer := &crdv1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: name + ".n1"},
		Spec:       crdv1alpha1.ResourceSpec{ResourceDefinitionName: name, NodeName: "n1"},
		Status: crdv1alpha1.ResourceStatus{Shared: []crdv1alpha1.ResourceSharedStatus{
			{VolumeNumber: 0, RequestedPhysicalSizeKib: 8192},
		}},
	}

	cli := newClient(t, space, vol, writer)

	_ = leading(t, cli, lvm).pass(t.Context())

	if !meta.IsStatusConditionTrue(getVolume(t, cli, name).Status.Conditions, crdv1alpha1.SharedVolumeConditionExtendFailed) {
		t.Fatalf("conditions %+v", getVolume(t, cli, name).Status.Conditions)
	}

	err := cli.Delete(t.Context(), writer)
	if err != nil {
		t.Fatal(err)
	}

	_ = leading(t, cli, lvm).pass(t.Context())

	if !meta.IsStatusConditionFalse(getVolume(t, cli, name).Status.Conditions, crdv1alpha1.SharedVolumeConditionExtendFailed) {
		t.Fatalf("still failed with nothing to extend: %+v", getVolume(t, cli, name).Status.Conditions)
	}
}

// D58 for growth: an lvextend that succeeded while the record of the
// metadata failed (ErrNotRecorded) is no failed extension. The volume
// gets no ExtendFailed and nothing counts as lacking; the next pass
// records the write from the pending note and settles the volume's size.
func TestAnUnrecordedExtendIsNoFailedExtension(t *testing.T) {
	t.Parallel()

	const name = "pvc-extend-unrecorded"

	lvm := vg.NewFake()
	vol := volume(name, func(v *crdv1alpha1.SharedVolume) { v.Spec.PhysicalSizeKib = 4096 })
	cli := newClient(t, initialised(lvm), vol, blockstorNode(self))
	c := leading(t, cli, lvm)

	err := c.pass(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	// The volume is to grow, and status.coordinator is lost before the
	// extension is recorded, as on the stand (B7).
	fresh := getVolume(t, cli, name)
	fresh.Spec.PhysicalSizeKib = 8192

	err = cli.Update(t.Context(), &fresh)
	if err != nil {
		t.Fatal(err)
	}

	clearCoordinator(t, cli)

	space := getSpace(t, cli)

	lvs, err := c.lvs(t.Context(), &space, []string{"/dev/sdb"})
	if err != nil {
		t.Fatal(err)
	}

	fresh = getVolume(t, cli, name)

	lacking, err := c.extendVolume(t.Context(), &space, []string{"/dev/sdb"}, &fresh, lvs)
	if !errors.Is(err, ErrNotRecorded) || lacking != 0 {
		t.Fatalf("lacking %d, err %v; want 0 and ErrNotRecorded", lacking, err)
	}

	if lv, _ := lvm.LV(name + "_00000"); lv.SizeKib != 8192 {
		t.Fatalf("lv %+v", lv)
	}

	if got := meta.FindStatusCondition(getVolume(t, cli, name).Status.Conditions,
		crdv1alpha1.SharedVolumeConditionExtendFailed); got != nil {
		t.Fatalf("ExtendFailed for an extension that happened: %+v", got)
	}

	// The next pass re-asserts the coordinator and settles the size; the
	// next write, here the create of another volume, records the
	// extension from the pending note before its own command, instead of
	// stopping the space.
	err = cli.Create(t.Context(), volume("pvc-after-extend"))
	if err != nil {
		t.Fatal(err)
	}

	for range 2 {
		_ = c.pass(t.Context())
	}

	space = getSpace(t, cli)
	if space.Status.VGSeqno != lvm.Seqno ||
		meta.IsStatusConditionFalse(space.Status.Conditions, crdv1alpha1.SharedSpaceConditionMetadataConsistent) {
		t.Fatalf("recorded seqno %d of %d, conditions %+v", space.Status.VGSeqno, lvm.Seqno, space.Status.Conditions)
	}

	if got := getVolume(t, cli, name).Status.PhysicalSizeKib; got != 8192 {
		t.Fatalf("physicalSizeKib %d", got)
	}
}

// D58 for growth: while the record of an lvextend is pending, no other
// extension runs, none is taken for failed, and the command left its
// "metadata command" log line. Once the record goes through, growth
// resumes from the pending note.
func TestGrowthWaitsForAPendingRecord(t *testing.T) {
	t.Parallel()

	const name = "pvc-grow-pending"

	var refuse atomic.Bool

	lvm := vg.NewFake()
	vol := volume(name, func(v *crdv1alpha1.SharedVolume) { v.Spec.PhysicalSizeKib = 4096 })
	cli := refusingClient(t, &refuse, initialised(lvm), vol, blockstorNode(self))
	c := leading(t, cli, lvm)

	var out strings.Builder

	c.cfg.Log = funcr.New(func(prefix, args string) { out.WriteString(prefix + " " + args + "\n") }, funcr.Options{})

	err := c.pass(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	grow := func(kib int64) {
		t.Helper()

		fresh := getVolume(t, cli, name)
		fresh.Spec.PhysicalSizeKib = kib

		err := cli.Update(t.Context(), &fresh)
		if err != nil {
			t.Fatal(err)
		}
	}

	refuse.Store(true)
	grow(8192)

	_ = c.pass(t.Context())

	if lv, _ := lvm.LV(name + "_00000"); lv.SizeKib != 8192 {
		t.Fatalf("the first extension did not run: %+v", lv)
	}

	writes := len(lvm.Writes())

	grow(12288)

	for range 3 {
		_ = c.pass(t.Context())
	}

	if got := lvm.Writes()[writes:]; len(got) != 0 {
		t.Fatalf("extended while the record was pending: %v", got)
	}

	if got := meta.FindStatusCondition(getVolume(t, cli, name).Status.Conditions,
		crdv1alpha1.SharedVolumeConditionExtendFailed); got != nil && got.Status == metav1.ConditionTrue {
		t.Fatalf("ExtendFailed while the record was pending: %+v", got)
	}

	line := `"msg"="metadata command" "space"="` + spaceID + `" "command"="lvextend ` + name + `_00000 to 8192 KiB"`
	if !strings.Contains(out.String(), line) {
		t.Fatalf("no log line %s in\n%s", line, out.String())
	}

	refuse.Store(false)

	for range 3 {
		_ = c.pass(t.Context())
	}

	if lv, _ := lvm.LV(name + "_00000"); lv.SizeKib != 12288 {
		t.Fatalf("growth did not resume: %+v", lv)
	}

	space := getSpace(t, cli)
	if space.Status.VGSeqno != lvm.Seqno || getVolume(t, cli, name).Status.PhysicalSizeKib != 12288 {
		t.Fatalf("seqno %d of %d, volume %+v", space.Status.VGSeqno, lvm.Seqno, getVolume(t, cli, name).Status)
	}
}
