// SPDX-License-Identifier: Apache-2.0

package attacher_test

import (
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
)

// S19, C12: a member that joins as a standby maps the chain's frozen
// layers read-only before it reports the epoch, and nothing else: no
// top, no daemon on the image.
func TestAStandbyMapsTheChain(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{other, self}, WriterNode: other})
	chained(t, e)
	e.setReport(t, other, crdv1alpha1.ResourceSharedStatus{
		ObservedEpoch: 3, State: crdv1alpha1.ResourceSharedStateActive, ImageOpenEpoch: opened(3),
	})

	if _, err := e.sync(t); err != nil {
		t.Fatal(err)
	}

	if !e.lvm.MappedReadOnly(lvName) || !e.lvm.MappedReadOnly(layer.LVName(layerB)) {
		t.Fatalf("the chain is not mapped read-only: %v", e.lvm.Commands())
	}

	if top, _ := e.lvm.LV(layer.LVName(topC)); top.Active || slices.Contains(fake.events, "attach") {
		t.Fatalf("events %v, top %+v", fake.events, top)
	}

	if got := sharedOf(e.replica(t, self)); got.ObservedEpoch != 3 || got.ImageOpenEpoch != nil {
		t.Fatalf("report %+v", got)
	}
}

// S19: a writer that gives the image up deactivates its top and keeps
// the chain mapped; when it takes the image again, the takeover
// activates only the top.
func TestAFormerWriterKeepsTheChainAndTakesOnlyTheTop(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 5, Nodes: []string{self, other}, WriterNode: other})
	chained(t, e)
	fake.standby, fake.dev.Exists = true, true

	for _, name := range []string{lvName, layer.LVName(layerB)} {
		lv, _ := e.lvm.LV(name)
		lv.Active, lv.ReadOnly = true, true
		e.lvm.SetLV(&lv)
	}

	top, _ := e.lvm.LV(layer.LVName(topC))
	top.Active = true
	e.lvm.SetLV(&top)

	e.setReport(t, self, crdv1alpha1.ResourceSharedStatus{
		ObservedEpoch: 4, State: crdv1alpha1.ResourceSharedStateActive, ImageOpenEpoch: opened(4),
	})

	if _, err := e.sync(t); err != nil {
		t.Fatal(err)
	}

	if top, _ = e.lvm.LV(layer.LVName(topC)); top.Active {
		t.Fatal("the top is still active")
	}

	for _, name := range []string{lvName, layer.LVName(layerB)} {
		if lv, _ := e.lvm.LV(name); !lv.Active {
			t.Fatalf("the layer %s was unmapped: %v", name, e.lvm.Commands())
		}
	}

	// The image comes back to this node: only the top is activated.
	setAttach(t, e, crdv1alpha1.SharedVolumeAttach{Epoch: 6, Nodes: []string{self, other}, WriterNode: self})
	e.setReport(t, other, crdv1alpha1.ResourceSharedStatus{ObservedEpoch: 6, State: crdv1alpha1.ResourceSharedStateActive})

	before := len(e.lvm.Commands())

	// The intent, then the direct read and the activation.
	for range 2 {
		if _, err := e.sync(t); err != nil {
			t.Fatal(err)
		}
	}

	activations := slices.DeleteFunc(slices.Clone(e.lvm.Commands()[before:]), func(c string) bool {
		return !strings.HasPrefix(c, "lvchange -ay")
	})
	if !slices.Equal(slices.Compact(activations), []string{"lvchange -ay " + layer.LVName(topC)}) {
		t.Fatalf("activations %v", activations)
	}

	if open := sharedOf(e.replica(t, self)).ImageOpenEpoch; open == nil || *open != 6 {
		t.Fatalf("the image was not taken: %v", open)
	}
}

func setAttach(t *testing.T, e *env, attach crdv1alpha1.SharedVolumeAttach) {
	t.Helper()

	var vol crdv1alpha1.SharedVolume

	err := e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol)
	if err != nil {
		t.Fatal(err)
	}

	vol.Spec.Attach = attach

	err = e.cli.Update(t.Context(), &vol)
	if err != nil {
		t.Fatal(err)
	}
}
