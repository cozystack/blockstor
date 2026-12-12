// SPDX-License-Identifier: Apache-2.0

package attacher_test

import (
	"context"
	"sync"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// failOnce fails the first deactivation of one LV, as a pass cut short
// by its deadline does.
type failOnce struct {
	vg.LVM

	name string
	once sync.Once
}

func (f *failOnce) LVDeactivate(ctx context.Context, vgName string, devs []string, name string) error {
	failed := false

	if name == f.name {
		f.once.Do(func() { failed = true })
	}

	if failed {
		return context.DeadlineExceeded
	}

	return f.LVM.LVDeactivate(ctx, vgName, devs, name) //nolint:wrapcheck // the fake's error
}

// releasing moves the volume's attach to epoch 4 with this node
// releasing.
func releasing(t *testing.T, e *env) {
	t.Helper()

	var vol crdv1alpha1.SharedVolume

	if err := e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol); err != nil {
		t.Fatal(err)
	}

	vol.Spec.Attach = crdv1alpha1.SharedVolumeAttach{
		Epoch: 4, Releasing: []crdv1alpha1.SharedVolumeRelease{{Node: self, SinceEpoch: 4}},
	}

	if err := e.cli.Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}
}

// drainedAndReleased: once the controller drained the reported release,
// the replica counts as released (D36).
func drainedAndReleased(t *testing.T, e *env) {
	t.Helper()

	e.drain(t)

	result, err := e.sync(t)
	if err != nil || !result.Released {
		t.Fatalf("drained: %+v %v", result, err)
	}
}

// Review r3 M2: a release cut short after the top went does not confirm
// on the next pass while the chain is still mapped; that pass unmaps the
// chain first.
func TestAnInterruptedReleaseUnmapsTheChainBeforeItConfirms(t *testing.T) {
	t.Parallel()

	e, _ := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)
	e.syncThin(t)

	e.att.LVM = &failOnce{LVM: e.att.LVM, name: layer.LVName(layerB)}

	releasing(t, e)

	if _, err := e.sync(t); err == nil {
		t.Fatal("the cut-short pass succeeded")
	}

	if lv, _ := e.lvm.LV(layer.LVName(topC)); lv.Active {
		t.Fatalf("the top is still mapped: %v", e.lvm.Commands())
	}

	result, err := e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	if lv, _ := e.lvm.LV(layer.LVName(layerB)); lv.Active {
		t.Fatalf("the release was confirmed with the chain mapped: %+v %+v", result, sharedOf(e.replica(t, self)))
	}

	if got := sharedOf(e.replica(t, self)); got.ReleasedEpoch != 4 {
		t.Fatalf("not released once the chain went: %+v %+v", result, got)
	}

	drainedAndReleased(t, e)
}

// Review r3 MINOR 1: a release does not confirm while a layer the volume
// dropped stays mapped, open here; it confirms once the layer went.
func TestAReleaseWaitsForALayerItDropped(t *testing.T) {
	t.Parallel()

	e, _ := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)
	e.syncThin(t)
	dropped(e, true)
	droppedBy(t, e, volKey)
	releasing(t, e)

	result, err := e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	if got := sharedOf(e.replica(t, self)); result.Released || got.ReleasedEpoch == 4 {
		t.Fatalf("the release was confirmed with a dropped layer open: %+v %+v", result, got)
	}

	dropped(e, false)

	result, err = e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	if got := sharedOf(e.replica(t, self)); got.ReleasedEpoch != 4 {
		t.Fatalf("not released once the layer closed: %+v %+v", result, got)
	}

	drainedAndReleased(t, e)

	if lv, _ := e.lvm.LV(layer.LVName(layerD)); lv.Active {
		t.Fatalf("the dropped layer is still mapped: %v", e.lvm.Commands())
	}
}

// Review r3 M3: a layer another volume dropped, still open by that
// volume's daemon, holds nothing of this writer's report.
func TestALayerAnotherVolumeDroppedHoldsNoEpoch(t *testing.T) {
	t.Parallel()

	e, _ := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)
	e.syncThin(t)
	dropped(e, true)
	droppedBy(t, e, "another")
	nextEpoch(t, e)

	if got := e.syncThin(t); got.ObservedEpoch != 4 {
		t.Fatalf("another volume's layer held the epoch: %+v", got)
	}
}

// Review r4 MINOR 4: a layer two volumes dropped, which only one's
// recorded graph still opens, holds the epoch of that one alone; one
// open by a daemon the node cannot name holds both.
func TestALayerTwoVolumesDroppedHoldsOnlyItsRecorder(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		open       bool
		recordedBy string
		held       bool
	}{
		"recorded by the other": {recordedBy: thin.VDUSEName("pvc-3", 0)},
		"recorded by its own":   {held: true},
		"open":                  {open: true, recordedBy: thin.VDUSEName("pvc-3", 0), held: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
			chained(t, e)
			e.syncThin(t)
			dropped(e, tc.open)
			droppedBy(t, e, volKey, "pvc-3-00000")
			nextEpoch(t, e)

			if !tc.open {
				fake.recorded = []string{"/dev/" + vgName + "/" + layer.LVName(layerD)}
				fake.recordedBy = tc.recordedBy
			}

			if got := e.syncThin(t); (got.ObservedEpoch == 3) != tc.held {
				t.Fatalf("held %v, want %v: %+v", got.ObservedEpoch == 3, tc.held, got)
			}
		})
	}
}

// Review r3 M3: while a layer the volume dropped holds its epoch back,
// the writer still reports its growth.
func TestAHeldEpochStillCarriesTheGrowth(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)
	e.syncThin(t)
	dropped(e, true)
	droppedBy(t, e, volKey)
	nextEpoch(t, e)

	fake.want = 9 << 30

	got := e.syncThin(t)
	if got.ObservedEpoch != 3 {
		t.Fatalf("the report names the epoch: %+v", got)
	}

	if got.RequestedPhysicalSizeKib != 9<<20 {
		t.Fatalf("the growth was held with the epoch: %+v", got)
	}
}

// Review r4 MINOR 3: a node that does not hold the volume, its last
// release confirmed, confirms each new epoch without reading the chain;
// a node with no report yet reads it once.
func TestANodeThatHoldsNothingConfirmsWithoutTheChain(t *testing.T) {
	t.Parallel()

	e, _ := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3})
	chained(t, e)
	dropped(e, false)
	droppedBy(t, e, volKey)

	if got := e.syncThin(t); got.ReleasedEpoch != 3 {
		t.Fatalf("the first pass: %+v", got)
	}

	if lv, _ := e.lvm.LV(layer.LVName(layerD)); lv.Active {
		t.Fatalf("a node with no report yet did not let go: %v", e.lvm.Commands())
	}

	// The layer mapped again shows whether the next pass reads the
	// chain: one that did would unmap it.
	dropped(e, false)
	nextEpoch(t, e)

	if got := e.syncThin(t); got.ObservedEpoch != 4 || got.ReleasedEpoch != 4 {
		t.Fatalf("the next epoch: %+v", got)
	}

	if lv, _ := e.lvm.LV(layer.LVName(layerD)); !lv.Active {
		t.Fatalf("a node that holds nothing read the chain: %v", e.lvm.Commands())
	}
}

// Review r5 MINOR 3: a node whose last release was confirmed but which
// maps a layer of the chain again, a standby whose report never landed,
// lets it go instead of confirming the epoch over it.
func TestANodeThatMapsTheChainAgainLetsItGo(t *testing.T) {
	t.Parallel()

	e, _ := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3})
	chained(t, e)

	if got := e.syncThin(t); got.ReleasedEpoch != 3 {
		t.Fatalf("the first pass: %+v", got)
	}

	e.setLV(func(lv *vg.LVInfo) { lv.Active, lv.ReadOnly = true, true })
	nextEpoch(t, e)

	if got := e.syncThin(t); got.ObservedEpoch != 4 || got.ReleasedEpoch != 4 {
		t.Fatalf("the next epoch: %+v", got)
	}

	if lv, _ := e.lvm.LV(lvName); lv.Active {
		t.Fatalf("a layer of the chain stays mapped: %v", e.lvm.Commands())
	}
}
