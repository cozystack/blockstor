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

package layer_test

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
	"github.com/cozystack/blockstor/pkg/store"
)

const space = "san-a"

func frozen(id, backingID string) crdv1alpha1.SharedLayer {
	l := crdv1alpha1.SharedLayer{
		ObjectMeta: metav1.ObjectMeta{Name: layer.ObjectName(space, id)},
		Spec: crdv1alpha1.SharedLayerSpec{
			SharedSpaceID: space, ID: id, LVName: layer.LVName(id), VirtualSizeKib: 1 << 20,
		},
		Status: crdv1alpha1.SharedLayerStatus{Phase: crdv1alpha1.SharedLayerPhaseReady},
	}

	if backingID != "" {
		l.Spec.Backing = layer.ObjectName(space, backingID)
	}

	return l
}

func entries(ids ...string) []crdv1alpha1.SharedChainEntry {
	out := make([]crdv1alpha1.SharedChainEntry, 0, len(ids))
	for _, id := range ids {
		out = append(out, crdv1alpha1.SharedChainEntry{Layer: layer.ObjectName(space, id), ID: id, LVName: layer.LVName(id)})
	}

	return out
}

func volume(name string, chainIDs ...string) crdv1alpha1.SharedVolume {
	return crdv1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: crdv1alpha1.SharedVolumeSpec{
			SharedSpaceID: space, ResourceDefinition: name, Format: crdv1alpha1.SharedVolumeFormatQcow2,
			Top:   &crdv1alpha1.SharedVolumeTop{ID: "ffff" + name[len(name)-4:], LVName: "bsl_top", PhysicalSizeKib: 4096},
			Chain: entries(chainIDs...),
		},
	}
}

func TestNamesAndIDs(t *testing.T) {
	t.Parallel()

	id, err := layer.NewID(bytes.NewReader([]byte{0x7f, 0x3c, 0x9e, 0x1a}))
	if err != nil || id != "7f3c9e1a" {
		t.Fatalf("NewID = %q, %v", id, err)
	}

	if got := layer.LVName(id); got != "bsl_7f3c9e1a" {
		t.Errorf("LVName = %q", got)
	}

	gotSpace, gotID, ok := layer.SplitObjectName(layer.ObjectName("san-a.x", id))
	if !ok || gotSpace != "san-a.x" || gotID != id {
		t.Errorf("SplitObjectName = %q %q %v", gotSpace, gotID, ok)
	}

	if got := layer.Backing(id); got != "blockstor-layer:7f3c9e1a" {
		t.Errorf("Backing = %q", got)
	}

	proto, format := layer.NodeNames(id)
	if proto != "proto-7f3c9e1a" || format != "fmt-7f3c9e1a" {
		t.Errorf("NodeNames = %q %q", proto, format)
	}

	random, err := layer.NewID(nil)
	if err != nil || len(random) != 8 {
		t.Errorf("NewID(nil) = %q, %v", random, err)
	}
}

// S4: freezing a top swaps the volume tags for the layer tags, a top of
// phase 2 included, and keeps the format and space.
func TestFreezeTags(t *testing.T) {
	t.Parallel()

	phase2 := []string{vg.TagDefinitionPrefix + "vm-a", vg.TagVolumePrefix + "0", vg.TagQcow2}
	add, del := layer.FreezeTags(phase2, space, "0000000a", "")

	if !slices.Equal(del, phase2[:2]) {
		t.Errorf("del = %v; want the definition and volume tags", del)
	}

	if !slices.Equal(add, []string{layer.TagSpacePrefix + space, layer.TagLayerPrefix + "0000000a"}) {
		t.Errorf("add = %v", add)
	}

	top := layer.TopTags(space, "vm-a", 0, "0000000b", "0000000a")
	add, del = layer.FreezeTags(top, space, "0000000b", "0000000a")

	if !slices.Contains(del, layer.TagTopPrefix+"0000000b") || slices.Contains(del, layer.TagParentPrefix+"0000000a") {
		t.Errorf("del = %v; want the top tag gone and the parent kept", del)
	}

	if !slices.Equal(add, []string{layer.TagLayerPrefix + "0000000b"}) {
		t.Errorf("add = %v", add)
	}

	if id, ok := layer.IDOf(top); !ok || id != "0000000b" {
		t.Errorf("IDOf(top) = %q %v", id, ok)
	}
}

// S14: direct dependants and holders, computed from the objects.
func TestGraph(t *testing.T) {
	t.Parallel()

	a, b, c := layer.ObjectName(space, "0000000a"), layer.ObjectName(space, "0000000b"), layer.ObjectName(space, "0000000c")

	layers := []crdv1alpha1.SharedLayer{frozen("0000000a", ""), frozen("0000000b", "0000000a"), frozen("0000000c", "")}
	layers[2].Spec.Releasing = []crdv1alpha1.SharedLayerRelease{{Volume: "vm-z-0000", SinceEpoch: 4}}

	vols := []crdv1alpha1.SharedVolume{volume("vm-a-0000", "0000000a", "0000000b"), volume("vm-b-0000", "0000000a")}
	snaps := []store.SnapshotLayerRef{{Definition: "vm-a", Snapshot: "s1", Layer: b}}

	g := layer.Build(vols, layers, snaps)

	for name, want := range map[string]crdv1alpha1.SharedLayerDependants{
		a: {Volumes: 1, Layers: 1},
		b: {Volumes: 1, Snapshots: 1},
		c: {},
	} {
		if got := g.Dependants(name); got != want {
			t.Errorf("Dependants(%s) = %+v, want %+v", name, got, want)
		}
	}

	if got := g.Holders(a); !slices.Equal(got, []string{"vm-a-0000", "vm-b-0000"}) {
		t.Errorf("Holders(a) = %v", got)
	}

	if got := g.Holders(c); !slices.Equal(got, []string{"vm-z-0000"}) {
		t.Errorf("Holders(c) = %v; want the releasing volume", got)
	}

	if !g.Hidden(a) || g.Hidden(b) {
		t.Errorf("Hidden(a) = %v, Hidden(b) = %v", g.Hidden(a), g.Hidden(b))
	}

	if !g.Referenced(c) || g.Referenced(layer.ObjectName(space, "0000000d")) {
		t.Error("Referenced: a releasing holder counts, an unknown layer does not")
	}
}

// S5: a chain with a writable layer outside a merge is not granted.
func TestCheckGrant(t *testing.T) {
	t.Parallel()

	ready, writable := frozen("0000000a", ""), frozen("0000000b", "0000000a")
	writable.Status.Permission = crdv1alpha1.SharedLayerPermissionReadWrite
	layers := map[string]crdv1alpha1.SharedLayer{ready.Name: ready, writable.Name: writable}

	if err := layer.CheckGrant(entries("0000000a"), layers); err != nil {
		t.Fatalf("a read-only chain: %v", err)
	}

	if err := layer.CheckGrant(entries("0000000a", "0000000b"), layers); err == nil {
		t.Fatal("a chain with a writable layer and no merge record was granted")
	}

	writable.Spec.Merge = &crdv1alpha1.SharedLayerMerge{Volume: "vm-a-0000", Node: "n1", Epoch: 3, Role: crdv1alpha1.SharedLayerMergeRoleBase}
	layers[writable.Name] = writable

	if err := layer.CheckGrant(entries("0000000a", "0000000b"), layers); err != nil {
		t.Fatalf("a writable layer under a merge record: %v", err)
	}

	if err := layer.CheckGrant(entries("0000000c"), layers); err == nil {
		t.Fatal("a chain through an unknown layer was granted")
	}
}

// S22, review r1 M12: a chain with a layer being removed is not granted,
// in any phase of the removal.
func TestCheckGrantRefusesALayerBeingRemoved(t *testing.T) {
	t.Parallel()

	now := metav1.Now()

	for name, mutate := range map[string]func(*crdv1alpha1.SharedLayer){
		"removing":         func(l *crdv1alpha1.SharedLayer) { l.Spec.Removing = true },
		"remove confirmed": func(l *crdv1alpha1.SharedLayer) { l.Spec.RemoveConfirmed = true },
		"deleted":          func(l *crdv1alpha1.SharedLayer) { l.DeletionTimestamp = &now },
	} {
		base, removed := frozen("0000000a", ""), frozen("0000000b", "0000000a")
		mutate(&removed)

		layers := map[string]crdv1alpha1.SharedLayer{base.Name: base, removed.Name: removed}

		if err := layer.CheckGrant(entries("0000000a", "0000000b"), layers); !errors.Is(err, layer.ErrReferenceRefused) {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

// S34: a layer whose id is a volume's top or next top is referenced, so a
// layer object left by a take that stopped early never takes the LV.
func TestGraphCountsTopsAndNextTops(t *testing.T) {
	t.Parallel()

	vol := volume("vm-a-0000", "0000000a")
	vol.Spec.Top = &crdv1alpha1.SharedVolumeTop{ID: "0000000b", LVName: "bsl_0000000b"}
	vol.Spec.NextTop = &crdv1alpha1.SharedVolumeTop{ID: "0000000c", LVName: "bsl_0000000c"}

	g := layer.Build([]crdv1alpha1.SharedVolume{vol}, nil, nil)

	for _, id := range []string{"0000000b", "0000000c"} {
		if !g.Referenced(layer.ObjectName(space, id)) {
			t.Errorf("%s is not referenced", id)
		}
	}

	if g.Referenced(layer.ObjectName(space, "0000000d")) {
		t.Error("an unknown layer is referenced")
	}
}
