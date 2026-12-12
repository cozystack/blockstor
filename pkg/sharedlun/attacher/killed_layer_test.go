// SPDX-License-Identifier: Apache-2.0

package attacher_test

import (
	"errors"
	"testing"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// D23, review r1 B1: a frozen layer of the chain whose mapping was
// killed and is closed is unmapped and mapped again read-only before the
// top; the volume is never served over the error table.
func TestAKilledLayerIsMappedAgainBeforeTheTop(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)
	e.lvm.SetLV(&vg.LVInfo{
		Name: layer.LVName(layerB), SizeKib: 4096, Active: true, Killed: true, Tags: layer.FrozenTags("san-a", layerB, layerA),
	})

	e.syncThin(t)

	deactivate := commandIndex(e.lvm, "lvchange -an "+layer.LVName(layerB))
	activate := commandIndex(e.lvm, "lvchange -ay --readonly "+layer.LVName(layerB))
	top := commandIndex(e.lvm, "lvchange -ay "+layer.LVName(topC))

	if deactivate < 0 || activate < deactivate || top < activate {
		t.Fatalf("commands %v", e.lvm.Commands())
	}

	if lv, _ := e.lvm.LV(layer.LVName(layerB)); lv.Killed || !lv.Active || !e.lvm.MappedReadOnly(lv.Name) {
		t.Fatalf("layer %+v", lv)
	}

	if fake.got == nil {
		t.Fatal("the volume was not served")
	}
}

// B1: a killed layer still open here is not mapped over: the volume's
// top is not mapped and the pass fails until the holder closes it.
func TestNoVolumeIsMappedOverAKilledOpenLayer(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)
	e.lvm.SetLV(&vg.LVInfo{
		Name: layer.LVName(layerB), SizeKib: 4096, Active: true, Killed: true, Open: true,
		Tags: layer.FrozenTags("san-a", layerB, layerA),
	})

	_, err := e.sync(t)
	if err == nil {
		t.Fatal("a volume was mapped over a killed open layer")
	}

	if top, _ := e.lvm.LV(layer.LVName(topC)); top.Active || fake.got != nil {
		t.Fatalf("top %+v, served %+v", top, fake.got)
	}
}

// B1: the sweep unmaps a killed frozen layer that nothing has open, even
// one a held volume lists; one still open stays.
func TestTheSweepUnmapsAKilledLayer(t *testing.T) {
	t.Parallel()

	e, _ := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)
	e.setLV(func(lv *vg.LVInfo) { lv.Active, lv.Killed, lv.Open = true, true, true })
	e.lvm.SetLV(&vg.LVInfo{
		Name: layer.LVName(layerB), SizeKib: 4096, Active: true, Killed: true, Tags: layer.FrozenTags("san-a", layerB, layerA),
	})

	// A killed top is the volume's, settled by its Sync (D23).
	top, _ := e.lvm.LV(layer.LVName(topC))
	top.Active, top.Killed = true, true
	e.lvm.SetLV(&top)

	err := e.att.Sweep(t.Context(), "san-a")
	if err != nil && !errors.Is(err, vg.ErrKilledButActive) {
		t.Fatal(err)
	}

	if lv, _ := e.lvm.LV(layer.LVName(layerB)); lv.Active {
		t.Fatalf("the killed layer is still mapped: %v", e.lvm.Commands())
	}

	if lv, _ := e.lvm.LV(lvName); !lv.Active {
		t.Fatal("a killed layer still open was unmapped")
	}

	if commandIndex(e.lvm, "lvchange -an "+layer.LVName(topC)) >= 0 {
		t.Fatalf("the sweep settled a killed top: %v", e.lvm.Commands())
	}
}
