// SPDX-License-Identifier: Apache-2.0

package attacher_test

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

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

// M1: a dropped layer a daemon still has open stays, and nothing goes
// while the writer's daemon does not run the recorded graph.
func TestTheWriterKeepsALayerTheGraphMayStillRead(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		open  bool
		graph *supervisor.Graph
	}{
		"open":   {open: true},
		"behind": {graph: &supervisor.Graph{Top: "/dev/vg/old", Live: true}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
			chained(t, e)
			dropped(e, tc.open)
			fake.graph = tc.graph

			e.syncThin(t)

			if lv, _ := e.lvm.LV(layer.LVName(layerD)); !lv.Active {
				t.Fatalf("the layer was unmapped: %v", e.lvm.Commands())
			}
		})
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
