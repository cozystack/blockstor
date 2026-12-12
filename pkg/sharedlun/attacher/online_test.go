// SPDX-License-Identifier: Apache-2.0

package attacher_test

import (
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// snapshotOnline records an online snapshot of the thin env's volume, as
// the controller does (5.2, step 3): its LV frozen as layer A under the
// new top C, at epoch 4.
func snapshotOnline(t *testing.T, e *env) {
	t.Helper()

	var vol crdv1alpha1.SharedVolume

	err := e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol)
	if err != nil {
		t.Fatal(err)
	}

	vol.Spec.Top = &crdv1alpha1.SharedVolumeTop{ID: topC, LVName: layer.LVName(topC), PhysicalSizeKib: 4096}
	vol.Spec.Chain = []crdv1alpha1.SharedChainEntry{{Layer: layer.ObjectName("san-a", layerA), ID: layerA, LVName: lvName}}
	vol.Spec.Attach.Epoch = 4

	err = e.cli.Update(t.Context(), &vol)
	if err != nil {
		t.Fatal(err)
	}

	e.lvm.SetLV(&vg.LVInfo{Name: layer.LVName(topC), SizeKib: 4096, Tags: layer.TopTags("san-a", rdName, 0, topC, layerA)})
}

// S23: the writer reports the epoch of an online snapshot only once its
// daemon runs the new top, confirmed; the old top's growth request is
// not carried to the new one (S21).
func TestWriterReportsTheSnapshotEpochOnceSwitched(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	oldTop, newTop := "/dev/"+vgName+"/"+lvName, "/dev/"+vgName+"/"+layer.LVName(topC)
	fake.graph = &supervisor.Graph{Top: oldTop, Live: true}
	fake.want = 9 << 30

	sync := func() crdv1alpha1.ResourceSharedStatus {
		t.Helper()

		_, err := e.sync(t)
		if err != nil {
			t.Fatal(err)
		}

		return sharedOf(e.replica(t, self))
	}

	if got := sync(); got.ObservedEpoch != 3 || got.RequestedPhysicalSizeKib != 9<<20 {
		t.Fatalf("before: %+v", got)
	}

	snapshotOnline(t, e)

	fake.want = 0

	if got := sync(); got.ObservedEpoch != 3 || got.TopID != "" {
		t.Fatalf("reported while the daemon writes the old top: %+v", got)
	}

	if fake.got == nil || fake.got.Image != newTop || len(fake.got.Backing) != 1 || fake.got.Backing[0].Image != oldTop {
		t.Fatalf("the pod was not asked for the recorded graph: %+v", fake.got)
	}

	fake.graph = &supervisor.Graph{Top: newTop}

	if got := sync(); got.ObservedEpoch != 3 {
		t.Fatalf("reported an unconfirmed graph: %+v", got)
	}

	fake.graph = &supervisor.Graph{Top: newTop, Live: true}

	got := sync()
	if got.ObservedEpoch != 4 || got.TopID != topC || got.RequestedPhysicalSizeKib != 0 {
		t.Fatalf("after the switch: %+v", got)
	}
}

// S24, review r1 MINOR 14: while no daemon runs, the writer reports the
// epoch only when the pod would start one on the recorded top, not on
// the old top a staged switch left in its record.
func TestNoDaemonOnAStagedTopHoldsTheSnapshotEpoch(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	oldTop, newTop := "/dev/"+vgName+"/"+lvName, "/dev/"+vgName+"/"+layer.LVName(topC)
	fake.graph = &supervisor.Graph{Top: oldTop, Live: true}

	sync := func() crdv1alpha1.ResourceSharedStatus {
		t.Helper()

		_, err := e.sync(t)
		if err != nil {
			t.Fatal(err)
		}

		return sharedOf(e.replica(t, self))
	}

	if got := sync(); got.ObservedEpoch != 3 {
		t.Fatalf("before: %+v", got)
	}

	snapshotOnline(t, e)

	fake.graph = &supervisor.Graph{Start: oldTop}

	if got := sync(); got.ObservedEpoch != 3 {
		t.Fatalf("reported while a revive starts on the old top: %+v", got)
	}

	fake.graph = &supervisor.Graph{Start: newTop}

	if got := sync(); got.ObservedEpoch != 4 || got.TopID != topC {
		t.Fatalf("held while a revive starts on the recorded top: %+v", got)
	}
}

// A pod with no record of the volume starts the daemon from the
// recorded graph it is asked for: its report is the intent's.
func TestNoDaemonAndNoRecordReportsTheSnapshotEpoch(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	snapshotOnline(t, e)

	fake.graph = &supervisor.Graph{}

	for range 2 {
		_, err := e.sync(t)
		if err != nil {
			t.Fatal(err)
		}
	}

	if got := sharedOf(e.replica(t, self)); got.ObservedEpoch != 4 || got.TopID != topC {
		t.Fatalf("held: %+v", got)
	}
}

// A pod that does not say what runs is not believed once the top
// changed under a daemon with the image open; while the top is the one
// it was started on, it is.
func TestAPodThatDoesNotSayHoldsTheSnapshotEpoch(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	fake.oldPod = true

	_, err := e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	if got := sharedOf(e.replica(t, self)); got.ObservedEpoch != 3 {
		t.Fatalf("before: %+v", got)
	}

	snapshotOnline(t, e)

	_, err = e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	if got := sharedOf(e.replica(t, self)); got.ObservedEpoch != 3 {
		t.Fatalf("an old pod's report named the snapshot's epoch: %+v", got)
	}
}

// An old pod is believed after an activation, whose report names no
// top: the daemon it starts opens the recorded chain.
func TestAPodThatDoesNotSayAfterAnActivationReports(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	fake.oldPod = true
	snapshotOnline(t, e)

	for range 2 {
		_, err := e.sync(t)
		if err != nil {
			t.Fatal(err)
		}
	}

	if got := sharedOf(e.replica(t, self)); got.ObservedEpoch != 4 || got.TopID != topC ||
		got.State != crdv1alpha1.ResourceSharedStateActive {
		t.Fatalf("held after an activation: %+v", got)
	}
}

// docs/storage-pool-lost.md 4.2: the consumer device's identity is the
// volume's, not its top's: a volume created with a top keeps the one it
// was served with across a snapshot, so the supervisor takes its own
// device over.
func TestTheConsumerUUIDOutlivesASnapshot(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})

	var vol crdv1alpha1.SharedVolume
	if err := e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol); err != nil {
		t.Fatal(err)
	}

	vol.UID = "0f0f0f0f-1111-2222-3333-444444444444"
	if err := e.cli.Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}

	if _, err := e.sync(t); err != nil {
		t.Fatal(err)
	}

	before := fake.got.DMUUID
	if before != "BSQ-vguuid-0f0f0f0f111122223333444444444444" {
		t.Fatalf("consumer uuid %q", before)
	}

	snapshotOnline(t, e)

	if _, err := e.sync(t); err != nil {
		t.Fatal(err)
	}

	if fake.got.DMUUID != before || fake.got.Image == "/dev/"+vgName+"/"+lvName {
		t.Fatalf("after the snapshot: %+v", fake.got)
	}
}
