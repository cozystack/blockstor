// SPDX-License-Identifier: Apache-2.0

/*
Copyright 2026 Cozystack contributors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package attacher_test

import (
	"slices"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

const (
	layerA = "0000000a"
	layerB = "0000000b"
	topC   = "0000000c"
)

// chained gives the thin env's volume the top C over layers A and B, the
// legacy LV being A, and puts B and C in the VG.
func chained(t *testing.T, e *env) {
	t.Helper()

	var vol crdv1alpha1.SharedVolume

	err := e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol)
	if err != nil {
		t.Fatal(err)
	}

	vol.Spec.Top = &crdv1alpha1.SharedVolumeTop{ID: topC, LVName: layer.LVName(topC), PhysicalSizeKib: 4096}
	vol.Spec.Chain = []crdv1alpha1.SharedChainEntry{
		{Layer: layer.ObjectName("san-a", layerA), ID: layerA, LVName: lvName},
		{Layer: layer.ObjectName("san-a", layerB), ID: layerB, LVName: layer.LVName(layerB)},
	}

	err = e.cli.Update(t.Context(), &vol)
	if err != nil {
		t.Fatal(err)
	}

	e.setLV(func(lv *vg.LVInfo) { lv.Tags = layer.FrozenTags("san-a", layerA, "") })
	e.lvm.SetLV(&vg.LVInfo{Name: layer.LVName(layerB), SizeKib: 4096, Tags: layer.FrozenTags("san-a", layerB, layerA)})
	e.lvm.SetLV(&vg.LVInfo{
		Name: layer.LVName(topC), SizeKib: 4096, Tags: layer.TopTags("san-a", rdName, 0, topC, layerB),
	})
}

func commandIndex(lvm *vg.Fake, command string) int {
	return slices.Index(lvm.Commands(), command)
}

// C5: the writer maps the chain read-only, then the top, and hands the
// daemon the chain bottom to top; its report names the top (S21).
func TestSyncMapsTheChainBeforeTheTop(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)

	_, err := e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	a := commandIndex(e.lvm, "lvchange -ay --readonly "+lvName)
	b := commandIndex(e.lvm, "lvchange -ay --readonly "+layer.LVName(layerB))
	top := commandIndex(e.lvm, "lvchange -ay "+layer.LVName(topC))

	if a < 0 || b < 0 || top < 0 || a > top || b > top {
		t.Fatalf("commands %v", e.lvm.Commands())
	}

	if !e.lvm.MappedReadOnly(lvName) || !e.lvm.MappedReadOnly(layer.LVName(layerB)) || e.lvm.MappedReadOnly(layer.LVName(topC)) {
		t.Fatal("the layers are not mapped read-only, or the top is")
	}

	want := []daemon.Layer{
		{ID: layerA, Image: "/dev/" + vgName + "/" + lvName},
		{ID: layerB, Image: "/dev/" + vgName + "/" + layer.LVName(layerB)},
	}
	if fake.got == nil || fake.got.Image != "/dev/"+vgName+"/"+layer.LVName(topC) || !slices.Equal(fake.got.Backing, want) {
		t.Fatalf("export %+v", fake.got)
	}

	if got := sharedOf(e.replica(t, self)); got.TopID != topC {
		t.Fatalf("report %+v", got)
	}

	// A pass that keeps the mapping maps nothing again.
	before := len(e.lvm.Commands())

	_, err = e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	for _, c := range e.lvm.Commands()[before:] {
		if c == "lvchange -ay --readonly "+lvName || c == "lvchange -ay --readonly "+layer.LVName(layerB) {
			t.Fatalf("a mapped layer was activated again: %v", e.lvm.Commands()[before:])
		}
	}
}

// C17 and S13: a release unmaps the layers that no other volume this node
// holds lists, after the top, before the report; a layer another held
// volume lists stays mapped.
func TestSyncReleaseUnmapsTheChain(t *testing.T) {
	t.Parallel()

	e, _ := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)

	// Another volume this node holds is built on A.
	err := e.cli.Create(t.Context(), &crdv1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-2-00000"},
		Spec: crdv1alpha1.SharedVolumeSpec{
			SharedSpaceID: "san-a", ResourceDefinition: "pvc-2", Format: crdv1alpha1.SharedVolumeFormatQcow2,
			VirtualSizeKib: 4096, Attach: crdv1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{self}, WriterNode: self},
			Chain: []crdv1alpha1.SharedChainEntry{{Layer: layer.ObjectName("san-a", layerA), ID: layerA, LVName: lvName}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	_, err = e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	var vol crdv1alpha1.SharedVolume

	_ = e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol)
	vol.Spec.Attach = crdv1alpha1.SharedVolumeAttach{
		Epoch: 4, Releasing: []crdv1alpha1.SharedVolumeRelease{{Node: self, SinceEpoch: 4}},
	}
	_ = e.cli.Update(t.Context(), &vol)

	result, err := e.sync(t)
	if err != nil || result.Released {
		t.Fatalf("release, still in releasing (D36): %+v %v", result, err)
	}

	top := commandIndex(e.lvm, "lvchange -an "+layer.LVName(topC))
	b := commandIndex(e.lvm, "lvchange -an "+layer.LVName(layerB))

	if top < 0 || b < top {
		t.Fatalf("commands %v", e.lvm.Commands())
	}

	if lv, _ := e.lvm.LV(lvName); !lv.Active {
		t.Fatal("a layer another held volume lists was unmapped")
	}

	if got := sharedOf(e.replica(t, self)); got.ReleasedEpoch != 4 {
		t.Fatalf("report %+v", got)
	}
}

// C4: the sweep keeps a frozen layer a held volume lists and kills one
// that none lists.
func TestSweepFrozenLayers(t *testing.T) {
	t.Parallel()

	e, _ := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)

	e.setLV(func(lv *vg.LVInfo) { lv.Active = true })
	e.lvm.SetLV(&vg.LVInfo{Name: layer.LVName(layerB), SizeKib: 4096, Active: true, Tags: layer.FrozenTags("san-a", layerB, layerA)})
	e.lvm.SetLV(&vg.LVInfo{Name: layer.LVName("0000000d"), SizeKib: 4096, Active: true, Tags: layer.FrozenTags("san-a", "0000000d", "")})

	err := e.att.Sweep(t.Context(), "san-a")
	if err != nil {
		t.Fatal(err)
	}

	for name, want := range map[string]bool{lvName: true, layer.LVName(layerB): true, layer.LVName("0000000d"): false} {
		if lv, _ := e.lvm.LV(name); lv.Active != want {
			t.Fatalf("%s active %v, want %v; commands %v", name, lv.Active, want, e.lvm.Commands())
		}
	}
}

// S21: the allocation a node reported for an older top is not the seed of
// the new top's growth loop, and does not carry into its report.
func TestSyncNewTopStartsFromItsOwnAllocation(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)
	e.setReport(t, other, crdv1alpha1.ResourceSharedStatus{VolumeNumber: 0, TopID: layerB, AllocatedKib: 8 << 20})
	e.setReport(t, self, crdv1alpha1.ResourceSharedStatus{
		VolumeNumber: 0, TopID: layerB, AllocatedKib: 8 << 20, RequestedPhysicalSizeKib: 9 << 20,
	})
	fake.allocated = 1 << 20

	_, err := e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	if fake.got == nil || fake.got.Allocated != 0 {
		t.Fatalf("seeded from another top: %+v", fake.got)
	}

	if got := sharedOf(e.replica(t, self)); got.TopID != topC || got.AllocatedKib != 1<<10 {
		t.Fatalf("report %+v", got)
	}
}
