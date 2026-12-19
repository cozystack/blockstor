// SPDX-License-Identifier: Apache-2.0

package attacher_test

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

const layerD = "0000000d"

// dropped maps a frozen layer D that the volume's chain no longer lists,
// as a merge's result leaves it, open or not.
func dropped(e *env, open bool) {
	e.lvm.SetLV(&vg.LVInfo{
		Name: layer.LVName(layerD), SizeKib: 4096, Active: true, ReadOnly: true, Open: open,
		Tags: layer.FrozenTags("san-a", layerD, layerB),
	})
}

// droppedBy records D's SharedLayer with volumes in releasing: the
// volumes whose chains dropped it (7.2).
func droppedBy(t *testing.T, e *env, volumes ...string) {
	t.Helper()

	releasing := make([]crdv1alpha1.SharedLayerRelease, 0, len(volumes))
	for _, volume := range volumes {
		releasing = append(releasing, crdv1alpha1.SharedLayerRelease{Volume: volume, SinceEpoch: 4})
	}

	err := e.cli.Create(t.Context(), &crdv1alpha1.SharedLayer{
		ObjectMeta: metav1.ObjectMeta{Name: layer.ObjectName("san-a", layerD)},
		Spec: crdv1alpha1.SharedLayerSpec{
			SharedSpaceID: "san-a", ID: layerD, LVName: layer.LVName(layerD), Releasing: releasing,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
}

// 7.2, C17, review r1 M1: once the writer's daemon runs the new graph,
// a layer the chain dropped is unmapped before the report that names
// the epoch.
func TestTheWriterUnmapsADroppedLayerBeforeItsReport(t *testing.T) {
	t.Parallel()

	e, _ := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)
	dropped(e, false)

	if got := e.syncThin(t); got.ObservedEpoch != 3 {
		t.Fatalf("report %+v", got)
	}

	if lv, _ := e.lvm.LV(layer.LVName(layerD)); lv.Active {
		t.Fatalf("the dropped layer is still mapped: %v", e.lvm.Commands())
	}

	for _, name := range []string{lvName, layer.LVName(layerB), layer.LVName(topC)} {
		if lv, _ := e.lvm.LV(name); !lv.Active {
			t.Fatalf("%s was unmapped: %v", name, e.lvm.Commands())
		}
	}
}

// M1: a dropped layer a daemon still has open, or a recorded graph
// opens, stays, and nothing goes while the writer's daemon does not run
// the recorded graph. Review r2 MINOR 2: the report does not name the
// epoch, so it does not confirm the drop, while such a layer stays.
func TestTheWriterKeepsALayerTheGraphMayStillRead(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		open     bool
		recorded bool
		graph    *supervisor.Graph
	}{
		"open":     {open: true},
		"recorded": {recorded: true},
		"behind":   {graph: &supervisor.Graph{Top: "/dev/vg/old", Live: true}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
			chained(t, e)

			if got := e.syncThin(t); got.ObservedEpoch != 3 {
				t.Fatalf("before: %+v", got)
			}

			// A merge's result drops D under a new epoch.
			dropped(e, tc.open)
			droppedBy(t, e, volKey)
			nextEpoch(t, e)
			fake.graph = tc.graph

			if tc.recorded {
				fake.recorded = []string{"/dev/" + vgName + "/" + layer.LVName(layerD)}
			}

			if got := e.syncThin(t); got.ObservedEpoch == 4 {
				t.Fatalf("the report names the epoch: %+v", got)
			}

			if lv, _ := e.lvm.LV(layer.LVName(layerD)); !lv.Active {
				t.Fatalf("the layer was unmapped: %v", e.lvm.Commands())
			}
		})
	}
}

// release moves the volume's attach to epoch 4 with this node
// releasing, and runs the pass that releases it.
func release(t *testing.T, e *env) {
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

	// D36: the release is reported, and the replica stays until the
	// controller drained it.
	result, err := e.sync(t)
	if got := sharedOf(e.replica(t, self)); err != nil || result.Released || got.ReleasedEpoch != 4 {
		t.Fatalf("release: %+v %+v %v", result, got, err)
	}

	e.drain(t)

	result, err = e.sync(t)
	if err != nil || !result.Released {
		t.Fatalf("drained: %+v %v", result, err)
	}
}

// C4, C5: a release keeps a layer of the chain that a recorded graph
// still opens.
func TestAReleaseKeepsAChainLayerARecordOpens(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)
	e.syncThin(t)

	fake.recorded = []string{"/dev/" + vgName + "/" + layer.LVName(layerB)}

	release(t, e)

	if lv, _ := e.lvm.LV(layer.LVName(layerB)); !lv.Active {
		t.Fatalf("a layer a record opens was unmapped: %v", e.lvm.Commands())
	}
}

// nextEpoch moves the volume's attach to the next epoch, its nodes kept.
func nextEpoch(t *testing.T, e *env) {
	t.Helper()

	var vol crdv1alpha1.SharedVolume

	if err := e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol); err != nil {
		t.Fatal(err)
	}

	vol.Spec.Attach.Epoch++

	if err := e.cli.Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}
}

// Review r2 MINOR 1: a release unmaps a layer a merge's result dropped
// from the chain before the pass that would have unmapped it: the
// release confirms the drop as well.
func TestAReleaseUnmapsALayerTheChainDropped(t *testing.T) {
	t.Parallel()

	e, _ := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)
	e.syncThin(t)
	dropped(e, false)
	release(t, e)

	if lv, _ := e.lvm.LV(layer.LVName(layerD)); lv.Active {
		t.Fatalf("the dropped layer is still mapped: %v", e.lvm.Commands())
	}
}

// M1: a layer another volume this node holds still lists stays mapped.
func TestTheWriterKeepsALayerAnotherVolumeLists(t *testing.T) {
	t.Parallel()

	e, _ := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)
	dropped(e, false)

	clone := &crdv1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "clone"},
		Spec: crdv1alpha1.SharedVolumeSpec{
			SharedSpaceID: "san-a",
			Attach:        crdv1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{self}},
			Chain:         []crdv1alpha1.SharedChainEntry{{ID: layerD, LVName: layer.LVName(layerD)}},
		},
	}

	err := e.cli.Create(t.Context(), clone)
	if err != nil {
		t.Fatal(err)
	}

	e.syncThin(t)

	if lv, _ := e.lvm.LV(layer.LVName(layerD)); !lv.Active {
		t.Fatalf("a layer the clone lists was unmapped: %v", e.lvm.Commands())
	}
}

// 7.2, M1: a standby's mapped set follows the chain too.
func TestAStandbyUnmapsADroppedLayer(t *testing.T) {
	t.Parallel()

	e, _ := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{other, self}, WriterNode: other})
	chained(t, e)
	dropped(e, false)
	e.setReport(t, other, crdv1alpha1.ResourceSharedStatus{
		ObservedEpoch: 3, State: crdv1alpha1.ResourceSharedStateActive, ImageOpenEpoch: opened(3),
	})

	if _, err := e.sync(t); err != nil {
		t.Fatal(err)
	}

	if lv, _ := e.lvm.LV(layer.LVName(layerD)); lv.Active {
		t.Fatalf("the dropped layer is still mapped: %v", e.lvm.Commands())
	}

	if !e.lvm.MappedReadOnly(layer.LVName(layerB)) {
		t.Fatal("the chain is not mapped")
	}
}

// M1: with the volume's object gone, its chain is not known; the kill
// of its mapping unmaps every closed layer no held volume lists.
func TestTheKillOfAVolumeWithoutItsObjectUnmapsItsLayers(t *testing.T) {
	t.Parallel()

	e, _ := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)
	e.syncThin(t)

	err := e.cli.Delete(t.Context(), &crdv1alpha1.SharedVolume{ObjectMeta: metav1.ObjectMeta{Name: volKey}})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := e.sync(t); err != nil {
		t.Fatal(err)
	}

	if lv, _ := e.lvm.LV(layer.LVName(layerB)); lv.Active {
		t.Fatalf("a layer of the gone volume is still mapped: %v", e.lvm.Commands())
	}
}

// 7.2, C4, C5, review r1 MINOR 16: a layer the chain dropped stays
// mapped, on the writer and on a standby, while a graph the node's
// supervisor recorded still opens it; it goes once no record does.
func TestAChainThatShrinksKeepsTheLayersARecordOpens(t *testing.T) {
	t.Parallel()

	for name, writer := range map[string]bool{"writer": true, "standby": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			nodes, writerNode := []string{self}, self
			if !writer {
				nodes, writerNode = []string{other, self}, other
			}

			e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: nodes, WriterNode: writerNode})
			chained(t, e)
			dropped(e, false)

			if !writer {
				e.setReport(t, other, crdv1alpha1.ResourceSharedStatus{
					ObservedEpoch: 3, State: crdv1alpha1.ResourceSharedStateActive, ImageOpenEpoch: opened(3),
				})
			}

			fake.recorded = []string{"/dev/" + vgName + "/" + layer.LVName(layerD)}

			if _, err := e.sync(t); err != nil {
				t.Fatal(err)
			}

			// The chain is mapped: the sync went past the unmap.
			if !e.lvm.MappedReadOnly(layer.LVName(layerB)) {
				t.Fatalf("the chain is not mapped: %v", e.lvm.Commands())
			}

			if lv, _ := e.lvm.LV(layer.LVName(layerD)); !lv.Active {
				t.Fatalf("a layer a record opens was unmapped: %v", e.lvm.Commands())
			}

			fake.recorded = nil

			if _, err := e.sync(t); err != nil {
				t.Fatal(err)
			}

			if lv, _ := e.lvm.LV(layer.LVName(layerD)); lv.Active {
				t.Fatalf("the dropped layer is still mapped: %v", e.lvm.Commands())
			}
		})
	}
}

// C4, review r1 MINOR 16: the sweep keeps a frozen layer no held volume
// lists while a graph the node's supervisor recorded opens it, as a
// revive would; a record in another VG does not keep it.
func TestSweepKeepsALayerARecordOpens(t *testing.T) {
	t.Parallel()

	for image, keep := range map[string]bool{
		"/dev/" + vgName + "/" + layer.LVName(layerD): true,
		"/dev/san_b/" + layer.LVName(layerD):          false,
	} {
		t.Run(image, func(t *testing.T) {
			t.Parallel()

			e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
			chained(t, e)
			dropped(e, false)

			fake.recorded = []string{image}

			err := e.att.Sweep(t.Context(), "san-a")
			if err != nil {
				t.Fatal(err)
			}

			if lv, _ := e.lvm.LV(layer.LVName(layerD)); lv.Active != keep {
				t.Fatalf("layer %+v, want kept %v; commands %v", lv, keep, e.lvm.Commands())
			}
		})
	}
}
