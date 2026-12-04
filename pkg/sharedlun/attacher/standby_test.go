// SPDX-License-Identifier: Apache-2.0

package attacher_test

import (
	"errors"
	"slices"
	"testing"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

func opened(epoch int64) *int64 { return &epoch }

// 9.1: the member that is not the writer gets the consumer's device and
// nothing else: no permit, no daemon on the image, no active LV. It
// reports Active with the device, the image not open, and whether
// requests wait on it.
func TestStandbyMemberHasNoImage(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{other, self}, WriterNode: other})
	e.setReport(t, other, crdv1alpha1.ResourceSharedStatus{
		ObservedEpoch: 3, State: crdv1alpha1.ResourceSharedStateActive, ImageOpenEpoch: opened(3),
	})

	if _, err := e.sync(t); err != nil {
		t.Fatal(err)
	}

	if slices.Contains(fake.events, "attach") || called(e.lvm, "lvchange -ay") || !slices.Contains(fake.events, "standby") {
		t.Fatalf("events %v, commands %v", fake.events, e.lvm.Commands())
	}

	res := e.replica(t, self)
	got := sharedOf(res)

	if got.State != crdv1alpha1.ResourceSharedStateActive || got.ObservedEpoch != 3 || got.ImageOpenEpoch != nil || got.Waiting {
		t.Fatalf("report %+v", got)
	}

	if len(res.Status.Volumes) != 1 || res.Status.Volumes[0].DevicePath != "/dev/mapper/bs-"+lvName {
		t.Fatalf("volumes %+v", res.Status.Volumes)
	}

	fake.waiting = true

	if _, err := e.sync(t); err != nil {
		t.Fatal(err)
	}

	if !sharedOf(e.replica(t, self)).Waiting {
		t.Fatal("waiting I/O is not reported")
	}
}

// 9.2, step 2: the writer gives the image up when the other member has
// requests waiting: the pod stands by (the permit goes inside it) while
// the LV is still active, then the LV is deactivated, and only then does
// the report drop imageOpenEpoch.
func TestWriterGivesUpForAWaitingMember(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self, other}, WriterNode: self})

	if _, err := e.sync(t); err != nil {
		t.Fatal(err)
	}

	if open := sharedOf(e.replica(t, self)).ImageOpenEpoch; open == nil || *open != 3 {
		t.Fatalf("the writer did not open the image: %v", open)
	}

	e.setReport(t, other, crdv1alpha1.ResourceSharedStatus{
		ObservedEpoch: 3, State: crdv1alpha1.ResourceSharedStateActive, Waiting: true,
	})

	// The deactivation is refused: the image stays reported open.
	e.lvm.Fail = map[string]bool{"lvchange": true}

	if _, err := e.sync(t); err == nil {
		t.Fatal("a refused deactivation was not an error")
	}

	if open := sharedOf(e.replica(t, self)).ImageOpenEpoch; open == nil {
		t.Fatal("the image was reported closed with the LV still active")
	}

	e.lvm.Fail = nil

	if _, err := e.sync(t); err != nil {
		t.Fatal(err)
	}

	if !fake.lvActiveAtStandby {
		t.Fatal("the LV was deactivated before the daemon gave the image up")
	}

	if lv, _ := e.lvm.LV(lvName); lv.Active {
		t.Fatal("the LV is still active")
	}

	got := sharedOf(e.replica(t, self))
	if got.State != crdv1alpha1.ResourceSharedStateActive || got.ImageOpenEpoch != nil || got.ObservedEpoch != 3 {
		t.Fatalf("report %+v", got)
	}
}

// 9.2, steps 4 and 5: a writer whose device stands by takes the image
// as at a first attach: the intent, then the direct read; while the
// other node still reports the image open it does not take it, and the
// read is made again on every pass, so a crash between the intent and
// the activation repeats it.
func TestNewWriterTakesTheImageThroughTheCheck(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 4, Nodes: []string{self, other}, WriterNode: self})
	fake.standby, fake.dev.Exists = true, true
	e.setReport(t, other, crdv1alpha1.ResourceSharedStatus{
		ObservedEpoch: 3, State: crdv1alpha1.ResourceSharedStateActive, ImageOpenEpoch: opened(3),
	})

	for range 2 {
		if _, err := e.sync(t); err != nil {
			t.Fatal(err)
		}

		if slices.Contains(fake.events, "attach") || called(e.lvm, "lvchange -ay") {
			t.Fatalf("took the image while it is open elsewhere: %v %v", fake.events, e.lvm.Commands())
		}
	}

	// The old writer gave it up.
	e.setReport(t, other, crdv1alpha1.ResourceSharedStatus{ObservedEpoch: 4, State: crdv1alpha1.ResourceSharedStateActive})

	if _, err := e.sync(t); err != nil {
		t.Fatal(err)
	}

	if fake.imageOpen == nil || *fake.imageOpen != 4 || !called(e.lvm, "lvchange -ay") {
		t.Fatalf("image open at attach %v, commands %v", fake.imageOpen, e.lvm.Commands())
	}

	if got := sharedOf(e.replica(t, self)); got.ImageOpenEpoch == nil || *got.ImageOpenEpoch != 4 || got.Waiting {
		t.Fatalf("report %+v", got)
	}
}

// A crash of the new writer after its intent and before the activation:
// on the next pass the other node has the image open again (it took it
// back), and the new writer does not activate on its stale intent.
func TestNewWriterRechecksAfterACrash(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 4, Nodes: []string{self, other}, WriterNode: self})
	fake.standby, fake.dev.Exists = true, true
	e.setReport(t, other, crdv1alpha1.ResourceSharedStatus{ObservedEpoch: 4, State: crdv1alpha1.ResourceSharedStateActive})

	// The intent is written, the activation fails: a crash at that point.
	e.lvm.Fail = map[string]bool{"lvchange": true}

	if _, err := e.sync(t); err == nil {
		t.Fatal("the failed activation was not an error")
	}

	if open := sharedOf(e.replica(t, self)).ImageOpenEpoch; open == nil {
		t.Fatal("no intent before the activation")
	}

	e.lvm.Fail = nil
	e.setReport(t, other, crdv1alpha1.ResourceSharedStatus{
		ObservedEpoch: 4, State: crdv1alpha1.ResourceSharedStateActive, ImageOpenEpoch: opened(4),
	})

	if _, err := e.sync(t); err != nil {
		t.Fatal(err)
	}

	if slices.Contains(fake.events, "attach") {
		t.Fatalf("took the image on a stale intent: %v", fake.events)
	}

	if lv, _ := e.lvm.LV(lvName); lv.Active {
		t.Fatal("activated on a stale intent")
	}
}

// A member that is no longer the writer, after a crash between the
// steps of giving up (the daemon quit, the LV still active), finishes
// them as a standby on the next pass.
func TestFormerWriterFinishesGivingUp(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 5, Nodes: []string{self, other}, WriterNode: other})
	fake.standby, fake.dev.Exists = true, true
	e.setLV(func(lv *vg.LVInfo) { lv.Active = true })
	e.setReport(t, self, crdv1alpha1.ResourceSharedStatus{
		ObservedEpoch: 4, State: crdv1alpha1.ResourceSharedStateActive, ImageOpenEpoch: opened(4),
	})

	if _, err := e.sync(t); err != nil {
		t.Fatal(err)
	}

	if lv, _ := e.lvm.LV(lvName); lv.Active || slices.Contains(fake.events, "attach") {
		t.Fatalf("events %v, LV %+v", fake.events, lv)
	}

	if got := sharedOf(e.replica(t, self)); got.ImageOpenEpoch != nil || got.ObservedEpoch != 5 {
		t.Fatalf("report %+v", got)
	}
}

var errPodTimeout = errors.New("the qsd pod did not answer in time")

// Q5: the standby of a member fails, as when the pod hangs in it, while
// its QEMU has the write lock and requests wait on the device. The
// member still reports both at the epoch, with the image not open, so
// that the writer gives the image up; the pass fails.
func TestAMemberWhoseStandbyFailsReportsWhatWaits(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{other, self}, WriterNode: other})
	fake.standbyErr = errPodTimeout
	fake.waiting, fake.holder = true, crdv1alpha1.ResourceSharedHolderWriteLocked

	if _, err := e.sync(t); !errors.Is(err, errPodTimeout) {
		t.Fatalf("sync: %v", err)
	}

	got := sharedOf(e.replica(t, self))
	if got.State != crdv1alpha1.ResourceSharedStateActive || got.ObservedEpoch != 3 || got.ImageOpenEpoch != nil ||
		!got.Waiting || got.Holder != crdv1alpha1.ResourceSharedHolderWriteLocked {
		t.Fatalf("report %+v", got)
	}

	// Later passes keep the report current while the standby fails.
	fake.waiting, fake.holder = false, crdv1alpha1.ResourceSharedHolderNone

	if _, err := e.sync(t); !errors.Is(err, errPodTimeout) {
		t.Fatalf("sync: %v", err)
	}

	if got := sharedOf(e.replica(t, self)); got.Waiting || got.Holder != crdv1alpha1.ResourceSharedHolderNone {
		t.Fatalf("report %+v", got)
	}
}

// Q5: a failed standby of a member that has not reported at the epoch
// and has nothing waiting reports nothing: the device may not exist.
func TestAFailedStandbyWithNothingWaitingReportsNothing(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{other, self}, WriterNode: other})
	fake.standbyErr = errPodTimeout

	if _, err := e.sync(t); !errors.Is(err, errPodTimeout) {
		t.Fatalf("sync: %v", err)
	}

	if got := sharedOf(e.replica(t, self)); got.State != "" || got.ObservedEpoch != 0 {
		t.Fatalf("report %+v", got)
	}
}

// Q5: a writer whose give-up fails in the pod has its LV active and is
// never reported with the image closed.
func TestAWriterWhoseGiveUpFailsKeepsTheImageReportedOpen(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self, other}, WriterNode: self})

	if _, err := e.sync(t); err != nil {
		t.Fatal(err)
	}

	e.setReport(t, other, crdv1alpha1.ResourceSharedStatus{
		ObservedEpoch: 3, State: crdv1alpha1.ResourceSharedStateActive, Waiting: true,
	})

	fake.standbyErr = errPodTimeout
	fake.waiting = true

	if _, err := e.sync(t); !errors.Is(err, errPodTimeout) {
		t.Fatalf("sync: %v", err)
	}

	if got := sharedOf(e.replica(t, self)); got.ImageOpenEpoch == nil || *got.ImageOpenEpoch != 3 || got.Waiting {
		t.Fatalf("report %+v", got)
	}
}
