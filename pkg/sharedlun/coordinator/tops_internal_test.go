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

package coordinator

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

const (
	idA = "0000000a"
	idB = "0000000b"
	idC = "0000000c"
)

// formats records the images formatted.
type formats struct{ got []string }

func (f *formats) Format(_ context.Context, path string, virtualBytes int64) error {
	f.got = append(f.got, fmt.Sprintf("%s %d", path, virtualBytes))

	return nil
}

func qcow2(v *crdv1alpha1.SharedVolume) {
	v.Spec.Format = crdv1alpha1.SharedVolumeFormatQcow2
	v.Spec.VirtualSizeKib = 1 << 20
}

func ready(v *crdv1alpha1.SharedVolume) { v.Status.Phase = crdv1alpha1.SharedVolumePhaseReady }

func withTop(id string, chain ...string) func(*crdv1alpha1.SharedVolume) {
	return func(v *crdv1alpha1.SharedVolume) {
		v.Spec.Top = &crdv1alpha1.SharedVolumeTop{ID: id, LVName: layer.LVName(id), PhysicalSizeKib: 4096}

		for _, c := range chain {
			v.Spec.Chain = append(v.Spec.Chain, crdv1alpha1.SharedChainEntry{
				Layer: layer.ObjectName(spaceID, c), ID: c, LVName: layer.LVName(c),
			})
		}
	}
}

func coordinatorWith(t *testing.T, cli client.Client, lvm *vg.Fake) (*Coordinator, *formats) {
	t.Helper()

	img := &formats{}
	c := leading(t, cli, lvm)
	c.cfg.Images = img

	return c, img
}

// S10: a volume created with a top (a restore) gets its LV under the
// top's name, an image with no backing in its header, the top's tags
// naming the layer under it, and status.top in place of status.lvUUID.
func TestCreateVolumeWithTop(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	cli := newClient(t, initialised(lvm), volume("pvc-r", qcow2, withTop(idB, idA)))
	c, img := coordinatorWith(t, cli, lvm)

	err := c.pass(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	tmp := "/dev/" + vgName + "/" + layer.LVName(idB) + "_new"
	if len(img.got) != 1 || img.got[0] != fmt.Sprintf("%s %d", tmp, int64(1)<<30) {
		t.Fatalf("formats %v", img.got)
	}

	lv, ok := lvm.LV(layer.LVName(idB))
	if !ok || lv.SizeKib != 4096 || lv.HasTag(vg.TagCreating) ||
		!lv.HasTag(layer.TagTopPrefix+idB) || !lv.HasTag(layer.TagParentPrefix+idA) || !lv.HasTag(vg.TagDefinitionPrefix+"pvc-r") {
		t.Fatalf("lv %+v %v", lv, ok)
	}

	vol := getVolume(t, cli, "pvc-r")
	if vol.Status.Phase != crdv1alpha1.SharedVolumePhaseReady || vol.Status.LVUUID != "" ||
		vol.Status.Top == nil || vol.Status.Top.ID != idB || vol.Status.Top.LVUUID != lv.UUID {
		t.Fatalf("status %+v", vol.Status)
	}
}

// S31 and 5.1: the next top is created and formatted while the volume is
// Ready, reported in status.nextTop; once the controller made it the top,
// status.top follows it, status.nextTop goes, and the top's tags name the
// frozen layer under it.
func TestNextTop(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	lvm.SetLV(&vg.LVInfo{Name: "pvc-1_00000", UUID: "u-first", SizeKib: 4096, Tags: []string{vg.TagQcow2}})

	vol := volume("pvc-1", qcow2, ready, func(v *crdv1alpha1.SharedVolume) {
		v.Spec.NextTop = &crdv1alpha1.SharedVolumeTop{ID: idB, LVName: layer.LVName(idB), PhysicalSizeKib: 2048, Pristine: true}
	})
	cli := newClient(t, initialised(lvm), vol)
	c, img := coordinatorWith(t, cli, lvm)

	err := c.pass(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	next, ok := lvm.LV(layer.LVName(idB))
	if !ok || next.SizeKib != 2048 || next.HasTag(vg.TagCreating) || !next.HasTag(layer.TagTopPrefix+idB) || len(img.got) != 1 {
		t.Fatalf("next top %+v %v, formats %v", next, ok, img.got)
	}

	got := getVolume(t, cli, "pvc-1")
	if got.Status.NextTop == nil || got.Status.NextTop.ID != idB || got.Status.NextTop.LVUUID != next.UUID ||
		!meta.IsStatusConditionTrue(got.Status.Conditions, crdv1alpha1.SharedVolumeConditionNextTopCreated) ||
		got.Status.CreatingNode != "" {
		t.Fatalf("status %+v", got.Status)
	}

	// A second pass creates nothing more.
	writes := len(lvm.Writes())

	err = c.pass(t.Context())
	if err != nil || len(lvm.Writes()) != writes {
		t.Fatalf("second pass: %v, writes %v", err, lvm.Writes()[writes:])
	}

	// The controller's switch: the first LV becomes layer A, B the top.
	got.Spec.Top, got.Spec.NextTop = got.Spec.NextTop, nil
	got.Spec.Chain = []crdv1alpha1.SharedChainEntry{{Layer: layer.ObjectName(spaceID, idA), ID: idA, LVName: "pvc-1_00000"}}

	err = cli.Update(t.Context(), &got)
	if err != nil {
		t.Fatal(err)
	}

	err = c.pass(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	got = getVolume(t, cli, "pvc-1")
	if got.Status.Top == nil || got.Status.Top.ID != idB || got.Status.NextTop != nil {
		t.Fatalf("status after the switch %+v", got.Status)
	}

	if top, _ := lvm.LV(layer.LVName(idB)); !top.HasTag(layer.TagParentPrefix + idA) {
		t.Fatalf("top tags %v", top.Tags)
	}
}

// Review r4 MINOR 6: status.nextTop goes with the spec.nextTop that
// named it, abandoned or replaced by another, so an ask under the same
// id later is not read as created.
func TestAnAbandonedNextTopLeavesTheStatus(t *testing.T) {
	t.Parallel()

	for name, then := range map[string]*crdv1alpha1.SharedVolumeTop{
		"abandoned": nil,
		"replaced":  {ID: idC, LVName: layer.LVName(idC), PhysicalSizeKib: 2048, Pristine: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			lvm := vg.NewFake()
			lvm.SetLV(&vg.LVInfo{Name: "pvc-1_00000", UUID: "u-first", SizeKib: 4096, Tags: []string{vg.TagQcow2}})

			cli := newClient(t, initialised(lvm), volume("pvc-1", qcow2, ready, func(v *crdv1alpha1.SharedVolume) {
				v.Spec.NextTop = &crdv1alpha1.SharedVolumeTop{ID: idB, LVName: layer.LVName(idB), PhysicalSizeKib: 2048, Pristine: true}
			}))
			c, _ := coordinatorWith(t, cli, lvm)

			if err := c.pass(t.Context()); err != nil {
				t.Fatal(err)
			}

			got := getVolume(t, cli, "pvc-1")
			if got.Status.NextTop == nil || got.Status.NextTop.ID != idB {
				t.Fatalf("not created: %+v", got.Status)
			}

			got.Spec.NextTop = then
			if err := cli.Update(t.Context(), &got); err != nil {
				t.Fatal(err)
			}

			if err := c.pass(t.Context()); err != nil {
				t.Fatal(err)
			}

			got = getVolume(t, cli, "pvc-1")
			if then == nil && got.Status.NextTop != nil {
				t.Fatalf("the abandoned next top stayed: %+v", got.Status.NextTop)
			}

			if then != nil && (got.Status.NextTop == nil || got.Status.NextTop.ID != idC) {
				t.Fatalf("the replaced next top: %+v", got.Status.NextTop)
			}
		})
	}
}

// S31: a next top that cannot be created is reported False with the
// reason, for the controller to fail the snapshot; the volume stays.
func TestNextTopCreateFails(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	lvm.SetLV(&vg.LVInfo{Name: "pvc-1_00000", UUID: "u", SizeKib: 4096})
	lvm.Fail = map[string]bool{"lvcreate": true}

	cli := newClient(t, initialised(lvm), volume("pvc-1", qcow2, ready, func(v *crdv1alpha1.SharedVolume) {
		v.Spec.NextTop = &crdv1alpha1.SharedVolumeTop{ID: idB, LVName: layer.LVName(idB), PhysicalSizeKib: 2048}
		v.Generation = 3
	}))
	c, _ := coordinatorWith(t, cli, lvm)

	_ = c.pass(t.Context())

	got := getVolume(t, cli, "pvc-1")

	cond := meta.FindStatusCondition(got.Status.Conditions, crdv1alpha1.SharedVolumeConditionNextTopCreated)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "LVCreateFailed" ||
		got.Status.NextTop != nil || got.Status.Phase != crdv1alpha1.SharedVolumePhaseReady {
		t.Fatalf("status %+v", got.Status)
	}

	// The failure names the generation of the ask, so a later ask does
	// not read it as its own.
	if cond.ObservedGeneration != got.Generation {
		t.Fatalf("observedGeneration %d, want %d", cond.ObservedGeneration, got.Generation)
	}

	if meta.IsStatusConditionFalse(got.Status.Conditions, crdv1alpha1.SharedVolumeConditionCreated) {
		t.Fatalf("the volume's own create reported failed: %+v", got.Status.Conditions)
	}
}

// S21: a growth request measured on another top does not count.
func TestGrowthOfAnotherTopIgnored(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	lvm.SetLV(&vg.LVInfo{Name: layer.LVName(idB), UUID: "u", SizeKib: 4096})

	vol := volume("pvc-1", qcow2, ready, withTop(idB, idA), func(v *crdv1alpha1.SharedVolume) {
		v.Spec.MaxPhysicalSizeKib = 1 << 20
	})
	res := &crdv1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-1.node-a"},
		Spec:       crdv1alpha1.ResourceSpec{ResourceDefinitionName: "pvc-1", NodeName: self},
		Status: crdv1alpha1.ResourceStatus{Shared: []crdv1alpha1.ResourceSharedStatus{
			{VolumeNumber: 0, TopID: idA, RequestedPhysicalSizeKib: 16384},
		}},
	}
	cli := newClient(t, initialised(lvm), vol, res)
	c, _ := coordinatorWith(t, cli, lvm)

	err := c.pass(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	if lv, _ := lvm.LV(layer.LVName(idB)); lv.SizeKib != 4096 {
		t.Fatalf("grew on another top's request: %+v", lv)
	}

	res.Status.Shared[0].TopID = idB

	err = cli.Update(t.Context(), res)
	if err != nil {
		t.Fatal(err)
	}

	err = c.pass(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	if lv, _ := lvm.LV(layer.LVName(idB)); lv.SizeKib != 16384 {
		t.Fatalf("the top's own request was not served: %+v", lv)
	}
}

func sharedLayer(id, lvName string, mutate ...func(*crdv1alpha1.SharedLayer)) *crdv1alpha1.SharedLayer {
	l := &crdv1alpha1.SharedLayer{
		ObjectMeta: metav1.ObjectMeta{Name: layer.ObjectName(spaceID, id), Finalizers: []string{crdv1alpha1.SharedLayerFinalizer}},
		Spec: crdv1alpha1.SharedLayerSpec{
			SharedSpaceID: spaceID, ID: id, LVName: lvName, VirtualSizeKib: 1 << 20,
		},
	}

	for _, m := range mutate {
		m(l)
	}

	return l
}

func getLayer(t *testing.T, cli client.Client, name string) crdv1alpha1.SharedLayer {
	t.Helper()

	var l crdv1alpha1.SharedLayer

	err := cli.Get(t.Context(), client.ObjectKey{Name: name}, &l)
	if err != nil {
		t.Fatal(err)
	}

	return l
}

// S5 and S4: a Ready layer gets permission r and the layer's tags in
// place of the volume's; a Freezing one is left as it is.
func TestFreezeLayer(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	topTags := layer.TopTags(spaceID, "pvc-1", 0, idA, "")
	lvm.SetLV(&vg.LVInfo{Name: "pvc-1_00000", UUID: "u-a", SizeKib: 4096, Tags: topTags})
	lvm.SetLV(&vg.LVInfo{Name: layer.LVName(idB), UUID: "u-b", SizeKib: 4096, Tags: layer.TopTags(spaceID, "pvc-2", 0, idB, "")})

	readyA := sharedLayer(idA, "pvc-1_00000", func(l *crdv1alpha1.SharedLayer) { l.Status.Phase = crdv1alpha1.SharedLayerPhaseReady })
	freezingB := sharedLayer(idB, layer.LVName(idB), func(l *crdv1alpha1.SharedLayer) {
		l.Status.Phase = crdv1alpha1.SharedLayerPhaseFreezing
	})
	cli := newClient(t, initialised(lvm), readyA, freezingB)
	c, _ := coordinatorWith(t, cli, lvm)

	err := c.pass(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	a, _ := lvm.LV("pvc-1_00000")
	if !lvm.ReadOnly("pvc-1_00000") || !a.HasTag(layer.TagLayerPrefix+idA) || a.HasTag(layer.TagTopPrefix+idA) ||
		a.HasTag(vg.TagDefinitionPrefix+"pvc-1") {
		t.Fatalf("A: read-only %v, tags %v", lvm.ReadOnly("pvc-1_00000"), a.Tags)
	}

	got := getLayer(t, cli, readyA.Name)
	if got.Status.Permission != crdv1alpha1.SharedLayerPermissionRead || got.Status.LVUUID != "u-a" {
		t.Fatalf("A status %+v", got.Status)
	}

	if lvm.ReadOnly(layer.LVName(idB)) || slices.ContainsFunc(lvm.Writes(), func(w string) bool {
		return w == "lvchange --permission r "+layer.LVName(idB)
	}) {
		t.Fatalf("a Freezing layer was frozen: %v", lvm.Writes())
	}

	// The next pass changes nothing.
	writes := len(lvm.Writes())

	err = c.pass(t.Context())
	if err != nil || len(lvm.Writes()) != writes {
		t.Fatalf("second pass: %v, writes %v", err, lvm.Writes()[writes:])
	}
}

func deleting(l *crdv1alpha1.SharedLayer) {
	now := metav1.Now()
	l.DeletionTimestamp = &now
}

// S22 and 7.2: a layer's LV goes only when the removal is confirmed and
// no volume's drop is unconfirmed.
func TestRemoveLayer(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		mutate  func(*crdv1alpha1.SharedLayer)
		removed bool
	}{
		"confirmed": {mutate: func(l *crdv1alpha1.SharedLayer) {
			deleting(l)
			l.Spec.Removing, l.Spec.RemoveConfirmed = true, true
		}, removed: true},
		"removing only": {mutate: func(l *crdv1alpha1.SharedLayer) {
			deleting(l)
			l.Spec.Removing = true
		}},
		"releasing": {mutate: func(l *crdv1alpha1.SharedLayer) {
			deleting(l)
			l.Spec.Removing, l.Spec.RemoveConfirmed = true, true
			l.Spec.Releasing = []crdv1alpha1.SharedLayerRelease{{Volume: "pvc-1-00000", SinceEpoch: 3}}
		}},
		"confirmed, not deleted": {mutate: func(l *crdv1alpha1.SharedLayer) {
			l.Spec.Removing, l.Spec.RemoveConfirmed = true, true
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			lvm := vg.NewFake()
			lvm.SetLV(&vg.LVInfo{Name: layer.LVName(idA), UUID: "u-a", SizeKib: 4096, Active: true})

			l := sharedLayer(idA, layer.LVName(idA), tc.mutate)
			cli := newClient(t, initialised(lvm), l)
			c, _ := coordinatorWith(t, cli, lvm)

			err := c.pass(t.Context())
			if err != nil {
				t.Fatal(err)
			}

			_, present := lvm.LV(layer.LVName(idA))
			got := getLayer(t, cli, l.Name)
			done := meta.IsStatusConditionTrue(got.Status.Conditions, SharedLayerConditionRemoved)

			if present == tc.removed || done != tc.removed {
				t.Fatalf("present %v, Removed %v; want removed %v", present, done, tc.removed)
			}
		})
	}
}

// S31: an LV of this phase that nothing names is removed after the
// grace, on a direct read; one a volume or a layer names is kept, and
// nothing is swept while another node may map an LV for a create.
func TestSweepOrphans(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	for _, id := range []string{idA, idB, idC} {
		lvm.SetLV(&vg.LVInfo{Name: layer.LVName(id), UUID: "u-" + id, SizeKib: 4096})
	}

	lvm.SetLV(&vg.LVInfo{Name: "pvc-1_00000", UUID: "u", SizeKib: 4096})

	vol := volume("pvc-1", qcow2, ready, func(v *crdv1alpha1.SharedVolume) {
		v.Spec.NextTop = &crdv1alpha1.SharedVolumeTop{ID: idB, LVName: layer.LVName(idB), PhysicalSizeKib: 4096}
		v.Status.NextTop = &crdv1alpha1.SharedVolumeTopStatus{ID: idB, LVUUID: "u-" + idB}
	})
	cli := newClient(t, initialised(lvm), vol, sharedLayer(idA, layer.LVName(idA)))
	c, _ := coordinatorWith(t, cli, lvm)

	now := time.Unix(1_000_000, 0)
	c.now = func() time.Time { return now }

	err := c.pass(t.Context())
	if _, ok := lvm.LV(layer.LVName(idC)); err != nil || !ok {
		t.Fatalf("removed before the grace: %v", err)
	}

	now = now.Add(OrphanGrace)

	err = c.pass(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	for id, want := range map[string]bool{idA: true, idB: true, idC: false} {
		if _, ok := lvm.LV(layer.LVName(id)); ok != want {
			t.Fatalf("%s present %v, want %v", id, ok, want)
		}
	}

	if _, ok := lvm.LV("pvc-1_00000"); !ok {
		t.Fatal("an LV of an older phase was swept")
	}
}

// A create another node may still map holds the sweep (rule 2).
func TestSweepWaitsForAForeignCreate(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	lvm.SetLV(&vg.LVInfo{Name: layer.LVName(idC), UUID: "u", SizeKib: 4096})

	vol := volume("pvc-1", qcow2, func(v *crdv1alpha1.SharedVolume) {
		// A next top's create of the previous coordinator, cut off.
		v.Status.Phase = crdv1alpha1.SharedVolumePhaseReady
		v.Status.CreatingNode = "node-b"
	})
	cli := newClient(t, initialised(lvm), vol)
	c, _ := coordinatorWith(t, cli, lvm)

	now := time.Unix(1_000_000, 0)
	c.now = func() time.Time { return now }

	for range 2 {
		_ = c.pass(t.Context())
		now = now.Add(OrphanGrace)
	}

	if _, ok := lvm.LV(layer.LVName(idC)); !ok {
		t.Fatal("swept while another node may map an LV for a create")
	}
}

// 8.1: deleting a volume removes its top and its next top, never a layer
// of its chain.
func TestRemoveVolumeKeepsItsChain(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	for _, name := range []string{"pvc-1_00000", layer.LVName(idB), layer.LVName(idC)} {
		lvm.SetLV(&vg.LVInfo{Name: name, UUID: "u-" + name, SizeKib: 4096})
	}

	vol := volume("pvc-1", qcow2, ready, func(v *crdv1alpha1.SharedVolume) {
		v.Spec.Top = &crdv1alpha1.SharedVolumeTop{ID: idB, LVName: layer.LVName(idB), PhysicalSizeKib: 4096}
		v.Spec.Chain = []crdv1alpha1.SharedChainEntry{{Layer: layer.ObjectName(spaceID, idA), ID: idA, LVName: "pvc-1_00000"}}
		v.Spec.NextTop = &crdv1alpha1.SharedVolumeTop{ID: idC, LVName: layer.LVName(idC), PhysicalSizeKib: 4096}
		now := metav1.Now()
		v.DeletionTimestamp = &now
	})
	cli := newClient(t, initialised(lvm), vol, sharedLayer(idA, "pvc-1_00000"))
	c, _ := coordinatorWith(t, cli, lvm)

	err := c.pass(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	for name, want := range map[string]bool{"pvc-1_00000": true, layer.LVName(idB): false, layer.LVName(idC): false} {
		if _, ok := lvm.LV(name); ok != want {
			t.Fatalf("%s present %v, want %v", name, ok, want)
		}
	}
}
